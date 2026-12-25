use std::collections::HashMap;
use std::env;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState,
};
use opentelemetry::{InstrumentationScope, KeyValue};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::{SpanData, SpanEvents, SpanExporter as _, SpanLinks};
use redis::AsyncCommands;
use redis::Value as RedisValue;
use redis::aio::ConnectionManager;
use silicore_mem::{TELEMETRY_GLOBAL_STREAM, task_state};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::state::{AppState, now_ms};
use crate::telemetry::{EventType, KernelTelemetryEvent};

/// Redis Streams consumer group name for OpenTelemetry GenAI OTLP export (`RFC-004 §3.2`).
pub const OTEL_CONSUMER_GROUP: &str = "otel";

const DEFAULT_GENAI_SCHEMA_URL: &str = "https://opentelemetry.io/schemas/1.42.0";
const DEFAULT_SERVICE_NAME: &str = "silicore-kernel";
const STALE_ENTRY_TTL_MS: u64 = 3_600_000;
const EVICTION_THRESHOLD: usize = 2048;

/// Configuration driving the opt-in OTLP GenAI exporter.
#[derive(Debug, Clone)]
pub struct OtelConfig {
    pub endpoint: String,
    pub protocol: String,
    pub service_name: String,
    pub schema_url: String,
}

impl OtelConfig {
    /// Returns `Some(config)` only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set and non-empty.
    pub fn from_env() -> Option<Self> {
        let endpoint = env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())?;
        let protocol = env::var("OTEL_EXPORTER_OTLP_PROTOCOL")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "http/json".to_owned());
        let service_name = env::var("OTEL_SERVICE_NAME")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_SERVICE_NAME.to_owned());
        let schema_url = env::var("SILICORE_OTEL_GENAI_SCHEMA_VERSION")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_GENAI_SCHEMA_URL.to_owned());
        Some(Self {
            endpoint,
            protocol,
            service_name,
            schema_url,
        })
    }

    pub fn traces_endpoint(&self) -> String {
        let trimmed = self.endpoint.trim_end_matches('/');
        if trimmed.ends_with("/v1/traces") {
            trimmed.to_owned()
        } else {
            format!("{trimmed}/v1/traces")
        }
    }
}

#[derive(Debug, Clone)]
struct WorkerInfo {
    provider: String,
    model_id: String,
    capability: String,
    updated_at_ms: u64,
}

#[derive(Debug, Clone)]
struct JobSpanStart {
    started_at_ms: u64,
    node_count: i64,
    span_id: String,
}

#[derive(Debug, Clone)]
struct TaskSpanState {
    started_at_ms: u64,
    span_id: String,
    parent_span_id: Option<String>,
    worker_id: Option<Uuid>,
    capability: String,
    truncated_tokens: i64,
}

#[derive(Debug, Clone)]
struct McpCallStart {
    started_at_ms: u64,
    span_id: String,
    parent_span_id: Option<String>,
    server_id: String,
    tool: String,
    rate_limit_wait_ms: i64,
}

#[derive(Default)]
struct CorrelationState {
    workers: HashMap<Uuid, WorkerInfo>,
    jobs: HashMap<Uuid, JobSpanStart>,
    tasks: HashMap<(Uuid, String), TaskSpanState>,
    mcp_calls: HashMap<String, McpCallStart>,
}

impl CorrelationState {
    fn maybe_evict(&mut self, now: u64) {
        let total = self.workers.len() + self.jobs.len() + self.tasks.len() + self.mcp_calls.len();
        if total <= EVICTION_THRESHOLD {
            return;
        }
        let cutoff = now.saturating_sub(STALE_ENTRY_TTL_MS);
        self.workers.retain(|_, v| v.updated_at_ms >= cutoff);
        self.jobs.retain(|_, v| v.started_at_ms >= cutoff);
        self.tasks.retain(|_, v| v.started_at_ms >= cutoff);
        self.mcp_calls.retain(|_, v| v.started_at_ms >= cutoff);
    }
}

fn epoch_ms(ts_ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ts_ms)
}

fn parse_trace_id(hex: &str) -> TraceId {
    TraceId::from_hex(hex).unwrap_or(TraceId::INVALID)
}

fn parse_span_id(hex: &str) -> SpanId {
    SpanId::from_hex(hex).unwrap_or(SpanId::INVALID)
}

#[allow(clippy::too_many_arguments)]
fn make_span_data(
    scope: &InstrumentationScope,
    name: String,
    kind: SpanKind,
    trace_id: &str,
    span_id: &str,
    parent_span_id: Option<&str>,
    start_ms: u64,
    end_ms: u64,
    attributes: Vec<KeyValue>,
    status: Status,
) -> SpanData {
    let end_ms = end_ms.max(start_ms);
    let span_context = SpanContext::new(
        parse_trace_id(trace_id),
        parse_span_id(span_id),
        TraceFlags::SAMPLED,
        false,
        TraceState::default(),
    );
    let parent_id = parent_span_id.map(parse_span_id).unwrap_or(SpanId::INVALID);

    SpanData {
        span_context,
        parent_span_id: parent_id,
        parent_span_is_remote: false,
        span_kind: kind,
        name: name.into(),
        start_time: epoch_ms(start_ms),
        end_time: epoch_ms(end_ms),
        attributes,
        dropped_attributes_count: 0,
        events: SpanEvents::default(),
        links: SpanLinks::default(),
        status,
        instrumentation_scope: scope.clone(),
    }
}

async fn ensure_consumer_group(redis: &mut ConnectionManager) -> Result<(), redis::RedisError> {
    let res: Result<String, redis::RedisError> = redis::cmd("XGROUP")
        .arg("CREATE")
        .arg(TELEMETRY_GLOBAL_STREAM)
        .arg(OTEL_CONSUMER_GROUP)
        .arg("0")
        .arg("MKSTREAM")
        .query_async(redis)
        .await;
    match res {
        Ok(_) => Ok(()),
        Err(err) if err.to_string().contains("BUSYGROUP") => Ok(()),
        Err(err) => Err(err),
    }
}

fn build_exporter(cfg: &OtelConfig) -> Result<SpanExporter, String> {
    let protocol = match cfg.protocol.to_ascii_lowercase().as_str() {
        "http/protobuf" | "http/proto" => Protocol::HttpBinary,
        _ => Protocol::HttpJson,
    };
    let mut exporter = SpanExporter::builder()
        .with_http()
        .with_protocol(protocol)
        .with_endpoint(cfg.traces_endpoint())
        .build()
        .map_err(|e| format!("failed to build OTLP SpanExporter: {e}"))?;

    let resource = Resource::builder()
        .with_service_name(cfg.service_name.clone())
        .with_schema_url(
            [KeyValue::new("service.version", env!("CARGO_PKG_VERSION"))],
            cfg.schema_url.clone(),
        )
        .build();
    exporter.set_resource(&resource);
    Ok(exporter)
}

/// Spawns the opt-in Redis Streams `otel` consumer group exporting GenAI spans via OTLP.
pub fn spawn_otel_exporter(
    state: AppState,
    cfg: OtelConfig,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let exporter = match build_exporter(&cfg) {
            Ok(exp) => exp,
            Err(err) => {
                warn!(error = %err, "disabling OTel exporter due to initialization error");
                return;
            }
        };

        let mut redis = state.redis.clone();
        if let Err(err) = ensure_consumer_group(&mut redis).await {
            warn!(error = %err, "otel exporter failed to create Redis consumer group");
            return;
        }

        let scope = InstrumentationScope::builder("silicore-kernel")
            .with_version(env!("CARGO_PKG_VERSION"))
            .with_schema_url(cfg.schema_url.clone())
            .build();

        let consumer_name = format!("otel-{}", Uuid::now_v7());
        let mut corr = CorrelationState::default();
        let mut rx = state.telemetry.subscribe();

        // Drain any pending entries assigned to this consumer on startup.
        let _ = drain_and_export(
            &mut redis,
            &exporter,
            &scope,
            &mut corr,
            &consumer_name,
            "0",
        )
        .await;

        let poll = Duration::from_millis(100);
        loop {
            if let Err(err) = drain_and_export(
                &mut redis,
                &exporter,
                &scope,
                &mut corr,
                &consumer_name,
                ">",
            )
            .await
            {
                warn!(error = %err, "otel exporter drain failed");
            }

            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        let _ = drain_and_export(&mut redis, &exporter, &scope, &mut corr, &consumer_name, ">").await;
                        break;
                    }
                }
                _ = rx.recv() => {}
                () = tokio::time::sleep(poll) => {}
            }
        }

        let _ = exporter.shutdown();
        debug!("otel exporter loop exited");
    })
}

async fn drain_and_export(
    redis: &mut ConnectionManager,
    exporter: &SpanExporter,
    scope: &InstrumentationScope,
    corr: &mut CorrelationState,
    consumer_name: &str,
    stream_id: &str,
) -> Result<(), String> {
    loop {
        // Non-blocking XREADGROUP so we never hold the shared ConnectionManager hostage.
        let raw: RedisValue = redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(OTEL_CONSUMER_GROUP)
            .arg(consumer_name)
            .arg("COUNT")
            .arg(64)
            .arg("STREAMS")
            .arg(TELEMETRY_GLOBAL_STREAM)
            .arg(stream_id)
            .query_async(redis)
            .await
            .map_err(|e| e.to_string())?;

        let entries = parse_xreadgroup_entries(raw);
        if entries.is_empty() {
            break;
        }

        let mut ack_ids = Vec::with_capacity(entries.len());
        let mut spans = Vec::new();

        for (entry_id, event_json) in entries {
            ack_ids.push(entry_id);
            let Some(raw_json) = event_json else {
                continue;
            };
            let ev = match serde_json::from_str::<KernelTelemetryEvent>(&raw_json) {
                Ok(e) => e,
                Err(err) => {
                    warn!(error = %err, "otel skipped unparseable telemetry event");
                    continue;
                }
            };
            if let Some(span) = process_event(redis, scope, corr, &ev).await {
                spans.push(span);
            }
        }

        corr.maybe_evict(now_ms());

        if !spans.is_empty()
            && let Err(err) = exporter.export(spans).await
        {
            warn!(error = %err, "OTLP span export failed; leaving batch unacked");
            return Err(err.to_string());
        }

        if !ack_ids.is_empty() {
            let mut cmd = redis::cmd("XACK");
            cmd.arg(TELEMETRY_GLOBAL_STREAM).arg(OTEL_CONSUMER_GROUP);
            for id in &ack_ids {
                cmd.arg(id);
            }
            let _: i64 = cmd.query_async(redis).await.map_err(|e| e.to_string())?;
        }

        if ack_ids.len() < 64 {
            break;
        }
    }

    Ok(())
}

async fn process_event(
    redis: &mut ConnectionManager,
    scope: &InstrumentationScope,
    corr: &mut CorrelationState,
    ev: &KernelTelemetryEvent,
) -> Option<SpanData> {
    let p = &ev.payload;
    match ev.event_type {
        EventType::CoreRegistered | EventType::CoreHeartbeatSummary => {
            if let Some(worker_id) = ev.worker_id {
                corr.workers.insert(
                    worker_id,
                    WorkerInfo {
                        provider: p
                            .get("provider")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_owned(),
                        model_id: p
                            .get("model_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_owned(),
                        capability: p
                            .get("capability")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_owned(),
                        updated_at_ms: ev.timestamp_ms,
                    },
                );
            }
            None
        }
        EventType::JobAdmitted => {
            if let Some(job_id) = ev.job_id {
                corr.jobs.insert(
                    job_id,
                    JobSpanStart {
                        started_at_ms: ev.timestamp_ms,
                        node_count: p.get("node_count").and_then(|v| v.as_i64()).unwrap_or(1),
                        span_id: ev.span_id.clone(),
                    },
                );
            }
            None
        }
        EventType::JobCompleted | EventType::JobFailed | EventType::JobBudgetAborted => {
            let job_id = ev.job_id?;
            let started = corr.jobs.remove(&job_id);
            let wall_ms = p.get("wall_time_ms").and_then(|v| v.as_u64()).unwrap_or(0);
            let start_ms = started
                .as_ref()
                .map(|j| j.started_at_ms)
                .unwrap_or_else(|| ev.timestamp_ms.saturating_sub(wall_ms));
            let span_id = started
                .as_ref()
                .map(|j| j.span_id.as_str())
                .unwrap_or(ev.span_id.as_str());
            let node_count = p
                .get("node_count")
                .and_then(|v| v.as_i64())
                .or_else(|| started.as_ref().map(|j| j.node_count))
                .unwrap_or(1);
            let tokens_used = p.get("tokens_used").and_then(|v| v.as_i64()).unwrap_or(0);
            let cost_usd = p.get("cost_usd").and_then(|v| v.as_f64()).unwrap_or(0.0);

            let status = if matches!(ev.event_type, EventType::JobCompleted) {
                Status::Ok
            } else {
                let msg = p
                    .get("abort_reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("job failed")
                    .to_owned();
                Status::error(msg)
            };

            let attrs = vec![
                KeyValue::new("gen_ai.operation.name", "invoke_agent"),
                KeyValue::new("gen_ai.agent.id", job_id.to_string()),
                KeyValue::new("silicore.dag.nodes", node_count),
                KeyValue::new("silicore.job.tokens_used", tokens_used),
                KeyValue::new("silicore.job.cost_usd", cost_usd),
            ];

            Some(make_span_data(
                scope,
                "invoke_agent silicore.job".to_owned(),
                SpanKind::Server,
                &ev.trace_id,
                span_id,
                None,
                start_ms,
                ev.timestamp_ms,
                attrs,
                status,
            ))
        }
        EventType::TaskDispatched => {
            if let (Some(job_id), Some(task_id)) = (ev.job_id, ev.task_id.clone()) {
                let capability = p
                    .get("capability")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown")
                    .to_owned();
                corr.tasks.insert(
                    (job_id, task_id),
                    TaskSpanState {
                        started_at_ms: ev.timestamp_ms,
                        span_id: ev.span_id.clone(),
                        parent_span_id: ev.parent_span_id.clone(),
                        worker_id: ev.worker_id,
                        capability,
                        truncated_tokens: 0,
                    },
                );
            }
            None
        }
        EventType::TaskStateChanged => {
            let from_state = p.get("from_state").and_then(|v| v.as_str()).unwrap_or("");
            let to_state = p.get("to_state").and_then(|v| v.as_str()).unwrap_or("");
            if from_state != "RUNNING"
                || !matches!(
                    to_state,
                    "COMPLETED" | "SUSPENDED_IO" | "RETRY_WAIT" | "FAILED"
                )
            {
                return None;
            }
            let job_id = ev.job_id?;
            let task_id = ev.task_id.clone()?;
            let task_state_entry = corr.tasks.remove(&(job_id, task_id.clone()));

            let worker_id = ev
                .worker_id
                .or_else(|| task_state_entry.as_ref().and_then(|t| t.worker_id));
            let worker_info = worker_id.and_then(|wid| corr.workers.get(&wid));

            let capability = p
                .get("capability")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .or_else(|| task_state_entry.as_ref().map(|t| t.capability.clone()))
                .or_else(|| worker_info.map(|w| w.capability.clone()))
                .unwrap_or_else(|| "unknown".to_owned());
            let provider = worker_info
                .map(|w| w.provider.clone())
                .unwrap_or_else(|| "unknown".to_owned());
            let model_id = worker_info
                .map(|w| w.model_id.clone())
                .unwrap_or_else(|| "unknown".to_owned());

            let start_ms = task_state_entry
                .as_ref()
                .map(|t| t.started_at_ms)
                .unwrap_or(ev.timestamp_ms);
            let span_id = task_state_entry
                .as_ref()
                .map(|t| t.span_id.as_str())
                .unwrap_or(ev.span_id.as_str());
            let parent_span_id = task_state_entry
                .as_ref()
                .and_then(|t| t.parent_span_id.as_deref())
                .or(ev.parent_span_id.as_deref())
                .or_else(|| corr.jobs.get(&job_id).map(|j| j.span_id.as_str()));
            let truncated_tokens = task_state_entry
                .as_ref()
                .map(|t| t.truncated_tokens)
                .unwrap_or(0);

            let mut attrs = vec![
                KeyValue::new("gen_ai.operation.name", "chat"),
                KeyValue::new("gen_ai.provider.name", provider),
                KeyValue::new("gen_ai.request.model", model_id.clone()),
                KeyValue::new("silicore.core.capability", capability),
                KeyValue::new("silicore.l1.truncated_tokens", truncated_tokens),
            ];

            // Best-effort read of per-turn token counts from Redis (never mutates telemetry schema).
            let tkey = task_state(job_id, &task_id);
            let in_tok: i64 = redis
                .hget::<_, _, Option<String>>(&tkey, "last_prompt_tokens")
                .await
                .ok()
                .flatten()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let out_tok: i64 = redis
                .hget::<_, _, Option<String>>(&tkey, "last_completion_tokens")
                .await
                .ok()
                .flatten()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            if in_tok > 0 {
                attrs.push(KeyValue::new("gen_ai.usage.input_tokens", in_tok));
            }
            if out_tok > 0 {
                attrs.push(KeyValue::new("gen_ai.usage.output_tokens", out_tok));
            }

            let status = if to_state == "FAILED" {
                let reason = p
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .unwrap_or("task failed")
                    .to_owned();
                Status::error(reason)
            } else {
                Status::Ok
            };

            Some(make_span_data(
                scope,
                format!("chat {model_id}"),
                SpanKind::Client,
                &ev.trace_id,
                span_id,
                parent_span_id,
                start_ms,
                ev.timestamp_ms,
                attrs,
                status,
            ))
        }
        EventType::McpCallStarted => {
            if let Some(call_id) = p.get("call_id").and_then(|v| v.as_str()) {
                corr.mcp_calls.insert(
                    call_id.to_owned(),
                    McpCallStart {
                        started_at_ms: ev.timestamp_ms,
                        span_id: ev.span_id.clone(),
                        parent_span_id: ev.parent_span_id.clone(),
                        server_id: p
                            .get("server_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_owned(),
                        tool: p
                            .get("tool")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_owned(),
                        rate_limit_wait_ms: 0,
                    },
                );
            }
            None
        }
        EventType::McpRateLimited => {
            if let Some(call_id) = p.get("call_id").and_then(|v| v.as_str())
                && let Some(wait_ms) = p.get("wait_ms").and_then(|v| v.as_i64())
                && let Some(entry) = corr.mcp_calls.get_mut(call_id)
            {
                entry.rate_limit_wait_ms = entry.rate_limit_wait_ms.saturating_add(wait_ms);
            }
            None
        }
        EventType::McpCallCompleted => {
            let call_id = p.get("call_id").and_then(|v| v.as_str())?;
            let started = corr.mcp_calls.remove(call_id);
            let server_id = p
                .get("server_id")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .or_else(|| started.as_ref().map(|c| c.server_id.clone()))
                .unwrap_or_else(|| "unknown".to_owned());
            let tool = p
                .get("tool")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .or_else(|| started.as_ref().map(|c| c.tool.clone()))
                .unwrap_or_else(|| "unknown".to_owned());
            let latency_ms = p.get("latency_ms").and_then(|v| v.as_u64()).unwrap_or(0);
            let wait_ms = p
                .get("wait_ms")
                .and_then(|v| v.as_i64())
                .or_else(|| started.as_ref().map(|c| c.rate_limit_wait_ms))
                .unwrap_or(0);
            let start_ms = started
                .as_ref()
                .map(|c| c.started_at_ms)
                .unwrap_or_else(|| ev.timestamp_ms.saturating_sub(latency_ms));
            let span_id = started
                .as_ref()
                .map(|c| c.span_id.as_str())
                .unwrap_or(ev.span_id.as_str());
            let parent_span_id = started
                .as_ref()
                .and_then(|c| c.parent_span_id.as_deref())
                .or(ev.parent_span_id.as_deref());
            let call_status = p.get("status").and_then(|v| v.as_str()).unwrap_or("ERROR");
            let status = if call_status == "OK" {
                Status::Ok
            } else {
                Status::error(call_status.to_owned())
            };

            let attrs = vec![
                KeyValue::new("gen_ai.operation.name", "execute_tool"),
                KeyValue::new("gen_ai.tool.name", tool.clone()),
                KeyValue::new("gen_ai.tool.call.id", call_id.to_owned()),
                KeyValue::new("silicore.mcp.server", server_id.clone()),
                KeyValue::new("silicore.mcp.rate_limit_wait_ms", wait_ms),
            ];

            Some(make_span_data(
                scope,
                format!("execute_tool {server_id}:{tool}"),
                SpanKind::Client,
                &ev.trace_id,
                span_id,
                parent_span_id,
                start_ms,
                ev.timestamp_ms,
                attrs,
                status,
            ))
        }
        EventType::L1Assembled
        | EventType::L3CasCommitted
        | EventType::L3CasConflict
        | EventType::RamPagedOut
        | EventType::RamPagedIn => {
            if ev.event_type == EventType::L1Assembled
                && let (Some(job_id), Some(task_id)) = (ev.job_id, ev.task_id.clone())
                && let Some(truncated) = p.get("truncated_tokens").and_then(|v| v.as_i64())
                && let Some(task_entry) = corr.tasks.get_mut(&(job_id, task_id))
            {
                task_entry.truncated_tokens = truncated;
            }

            let op = match ev.event_type {
                EventType::L1Assembled => "l1_assemble",
                EventType::L3CasCommitted => "l3_cas_commit",
                EventType::L3CasConflict => "l3_cas_conflict",
                EventType::RamPagedOut => "ram_page_out",
                EventType::RamPagedIn => "ram_page_in",
                _ => unreachable!(),
            };
            let mut attrs = Vec::new();
            if let Some(key) = p.get("key").and_then(|v| v.as_str()) {
                attrs.push(KeyValue::new("silicore.mem.key", key.to_owned()));
            }
            if let Some(ver) = p.get("actual_version").and_then(|v| v.as_i64()) {
                attrs.push(KeyValue::new("silicore.mem.version", ver));
            }
            if let Some(tier) = p.get("tier").and_then(|v| v.as_str()) {
                attrs.push(KeyValue::new("silicore.mem.tier", tier.to_owned()));
            }
            let status = match ev.event_type {
                EventType::L3CasCommitted => {
                    attrs.push(KeyValue::new("silicore.cas.result", "ok"));
                    Status::Ok
                }
                EventType::L3CasConflict => {
                    attrs.push(KeyValue::new("silicore.cas.result", "conflict"));
                    Status::error("CAS conflict")
                }
                _ => Status::Ok,
            };

            Some(make_span_data(
                scope,
                format!("silicore.mmu.{op}"),
                SpanKind::Internal,
                &ev.trace_id,
                &ev.span_id,
                ev.parent_span_id.as_deref(),
                ev.timestamp_ms,
                ev.timestamp_ms,
                attrs,
                status,
            ))
        }
        _ => None,
    }
}

fn parse_xreadgroup_entries(raw: RedisValue) -> Vec<(String, Option<String>)> {
    let RedisValue::Array(streams) = raw else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for stream in streams {
        let RedisValue::Array(stream_parts) = stream else {
            continue;
        };
        if stream_parts.len() != 2 {
            continue;
        }
        let RedisValue::Array(entries) = &stream_parts[1] else {
            continue;
        };
        for entry in entries {
            let RedisValue::Array(parts) = entry else {
                continue;
            };
            if parts.len() != 2 {
                continue;
            }
            let id = match &parts[0] {
                RedisValue::BulkString(b) => String::from_utf8_lossy(b).into_owned(),
                _ => continue,
            };
            let mut event_json = None;
            if let RedisValue::Array(kvs) = &parts[1] {
                for [k, v] in kvs.as_chunks::<2>().0 {
                    if let (RedisValue::BulkString(kb), RedisValue::BulkString(vb)) = (k, v)
                        && kb.as_slice() == b"event"
                    {
                        event_json = Some(String::from_utf8_lossy(vb).into_owned());
                    }
                }
            }
            out.push((id, event_json));
        }
    }
    out
}
