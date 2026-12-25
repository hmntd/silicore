use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::pin::Pin;
use std::str::FromStr;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::Stream;
use redis::AsyncCommands;
use redis::Value as RedisValue;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use silicore_dag::{CapabilityClass, TaskNode};
use silicore_mem::{
    ACTIVE_JOBS_KEY, TELEMETRY_GLOBAL_STREAM, TELEMETRY_SEQ_KEY, core_lease, core_meta, core_pool,
    job_events, job_meta, job_nodes, run_queue, task_state,
};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

use crate::CoreSummary;
use crate::archiver::query_job_events;
use crate::load_grouped_cores;
use crate::mcp::McpServerSummary;
use crate::state::{AppState, now_ms};
use crate::telemetry::KernelTelemetryEvent;

const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug, Deserialize)]
pub struct TelemetryStreamQuery {
    pub job_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
pub struct JobEventsQuery {
    #[serde(default)]
    pub after_seq: i64,
    #[serde(default = "default_events_limit")]
    pub limit: i64,
}

fn default_events_limit() -> i64 {
    500
}

#[derive(Debug, Serialize)]
pub struct JobEventsResponse {
    pub job_id: Uuid,
    pub events: Vec<KernelTelemetryEvent>,
    pub next_after_seq: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotNode {
    pub id: String,
    pub state: String,
    pub capability: String,
    pub attempt: u32,
    pub worker_id: Option<String>,
    pub depends_on: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotJob {
    pub job_id: Uuid,
    pub status: String,
    pub tokens_used: u64,
    pub cost_usd: f64,
    pub routing_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<String>,
    pub nodes: Vec<SnapshotNode>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TelemetrySnapshot {
    pub snapshot_seq_id: u64,
    pub timestamp_ms: u64,
    pub cores: BTreeMap<String, Vec<CoreSummary>>,
    pub run_queues: BTreeMap<String, u64>,
    pub mcp_servers: Vec<McpServerSummary>,
    pub jobs: Vec<SnapshotJob>,
}

struct ReceiverStream {
    rx: mpsc::Receiver<Result<Event, Infallible>>,
}

impl Stream for ReceiverStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// `GET /v1/telemetry/stream` SSE snapshot + gap-free monotonic delta stream (`RFC-004 §2.5`).
pub async fn telemetry_stream_handler(
    State(state): State<AppState>,
    Query(query): Query<TelemetryStreamQuery>,
    headers: HeaderMap,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    // Subscribe BEFORE reading the snapshot so zero live events are lost across the watermark.
    let mut rx = state.telemetry.subscribe();
    let (tx, out_rx) = mpsc::channel::<Result<Event, Infallible>>(256);

    tokio::spawn(async move {
        let snapshot = build_snapshot(&state, query.job_id).await;
        let snapshot_seq_id = snapshot.snapshot_seq_id;

        let snapshot_event = match Event::default()
            .event("snapshot")
            .id(snapshot_seq_id.to_string())
            .json_data(&snapshot)
        {
            Ok(ev) => ev,
            Err(err) => {
                warn!(error = %err, "failed to serialize SSE telemetry snapshot");
                return;
            }
        };

        if tx.send(Ok(snapshot_event)).await.is_err() {
            return;
        }

        let mut last_sent_seq = last_event_id.unwrap_or(snapshot_seq_id);
        let mut redis = state.redis.clone();

        if !replay_missed_events(&mut redis, query.job_id, &mut last_sent_seq, &tx).await {
            return;
        }

        loop {
            match rx.recv().await {
                Ok(ev) => {
                    if ev.seq_id <= last_sent_seq {
                        continue;
                    }
                    if let Some(filter_job) = query.job_id
                        && ev.job_id != Some(filter_job)
                    {
                        continue;
                    }
                    last_sent_seq = ev.seq_id;
                    let Ok(sse_ev) = Event::default()
                        .event("telemetry")
                        .id(ev.seq_id.to_string())
                        .json_data(&ev)
                    else {
                        continue;
                    };
                    if tx.send(Ok(sse_ev)).await.is_err() {
                        break;
                    }
                }
                Err(RecvError::Lagged(skipped)) => {
                    warn!(
                        skipped,
                        last_sent_seq, "SSE client lagged; replaying from Redis"
                    );
                    if !replay_missed_events(&mut redis, query.job_id, &mut last_sent_seq, &tx)
                        .await
                    {
                        break;
                    }
                }
                Err(RecvError::Closed) => break,
            }
        }
    });

    Sse::new(ReceiverStream { rx: out_rx }).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    )
}

async fn replay_missed_events(
    redis: &mut ConnectionManager,
    job_filter: Option<Uuid>,
    last_sent_seq: &mut u64,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> bool {
    let stream_key = match job_filter {
        Some(job_id) => job_events(job_id),
        None => TELEMETRY_GLOBAL_STREAM.to_owned(),
    };

    let raw: RedisValue = match redis::cmd("XRANGE")
        .arg(&stream_key)
        .arg("-")
        .arg("+")
        .query_async(redis)
        .await
    {
        Ok(v) => v,
        Err(err) => {
            warn!(error = %err, stream = %stream_key, "failed to replay telemetry events from Redis");
            return true;
        }
    };

    for ev in parse_xrange_events(raw) {
        if ev.seq_id <= *last_sent_seq {
            continue;
        }
        if let Some(filter_job) = job_filter
            && ev.job_id != Some(filter_job)
        {
            continue;
        }
        *last_sent_seq = ev.seq_id;
        let Ok(sse_ev) = Event::default()
            .event("telemetry")
            .id(ev.seq_id.to_string())
            .json_data(&ev)
        else {
            continue;
        };
        if tx.send(Ok(sse_ev)).await.is_err() {
            return false;
        }
    }

    true
}

fn parse_xrange_events(raw: RedisValue) -> Vec<KernelTelemetryEvent> {
    let RedisValue::Array(entries) = raw else {
        return Vec::new();
    };
    let mut events = Vec::new();
    for entry in entries {
        let RedisValue::Array(parts) = entry else {
            continue;
        };
        if parts.len() != 2 {
            continue;
        }
        if let RedisValue::Array(kvs) = &parts[1] {
            for [k, v] in kvs.as_chunks::<2>().0 {
                if let (RedisValue::BulkString(kb), RedisValue::BulkString(vb)) = (k, v)
                    && kb.as_slice() == b"event"
                    && let Ok(raw_json) = std::str::from_utf8(vb)
                    && let Ok(ev) = serde_json::from_str::<KernelTelemetryEvent>(raw_json)
                {
                    events.push(ev);
                }
            }
        }
    }
    events
}

async fn build_snapshot(state: &AppState, job_filter: Option<Uuid>) -> TelemetrySnapshot {
    let mut redis = state.redis.clone();

    let snapshot_seq_id: u64 = redis
        .get::<_, Option<String>>(TELEMETRY_SEQ_KEY)
        .await
        .ok()
        .flatten()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let cores = load_grouped_cores(&mut redis).await.unwrap_or_default();

    let mut run_queues = BTreeMap::new();
    for cap in CapabilityClass::ALL {
        let depth: u64 = redis.zcard(run_queue(cap)).await.unwrap_or(0);
        run_queues.insert(cap.as_str().to_owned(), depth);
    }

    let mcp_servers = state.mcp.list_servers().await;

    let mut job_ids: Vec<Uuid> = Vec::new();
    if let Some(jid) = job_filter {
        job_ids.push(jid);
    } else {
        let active: HashSet<String> = redis.smembers(ACTIVE_JOBS_KEY).await.unwrap_or_default();
        for s in active {
            if let Ok(jid) = Uuid::parse_str(&s) {
                job_ids.push(jid);
            }
        }
        job_ids.sort();
    }

    let mut jobs = Vec::with_capacity(job_ids.len());
    for job_id in job_ids {
        let jmeta: BTreeMap<String, String> =
            redis.hgetall(job_meta(job_id)).await.unwrap_or_default();
        if jmeta.is_empty() {
            continue;
        }
        let raw_nodes: BTreeMap<String, String> =
            redis.hgetall(job_nodes(job_id)).await.unwrap_or_default();
        let mut nodes = Vec::with_capacity(raw_nodes.len());
        for (task_id, node_json) in raw_nodes {
            let tmeta: BTreeMap<String, String> = redis
                .hgetall(task_state(job_id, &task_id))
                .await
                .unwrap_or_default();
            let depends_on = serde_json::from_str::<TaskNode>(&node_json)
                .map(|n| n.depends_on)
                .unwrap_or_default();
            nodes.push(SnapshotNode {
                id: task_id,
                state: tmeta.get("state").cloned().unwrap_or_default(),
                capability: tmeta.get("capability").cloned().unwrap_or_default(),
                attempt: tmeta
                    .get("attempt")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                worker_id: tmeta.get("worker_id").cloned(),
                depends_on,
            });
        }
        nodes.sort_by(|a, b| a.id.cmp(&b.id));

        jobs.push(SnapshotJob {
            job_id,
            status: jmeta.get("status").cloned().unwrap_or_default(),
            tokens_used: jmeta
                .get("tokens_used")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            cost_usd: jmeta
                .get("cost_usd")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0),
            routing_tokens: jmeta
                .get("routing_tokens")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            abort_reason: jmeta.get("abort_reason").cloned(),
            nodes,
        });
    }

    TelemetrySnapshot {
        snapshot_seq_id,
        timestamp_ms: now_ms(),
        cores,
        run_queues,
        mcp_servers,
        jobs,
    }
}

/// `GET /v1/jobs/{job_id}/events?after_seq=0&limit=500` historical replay from PostgreSQL.
pub async fn get_job_events_handler(
    State(state): State<AppState>,
    Path(job_id): Path<Uuid>,
    Query(query): Query<JobEventsQuery>,
) -> impl IntoResponse {
    let after_seq = query.after_seq.max(0);
    let limit = query.limit.clamp(1, 1000);

    match query_job_events(&state.pg, job_id, after_seq, limit).await {
        Ok(events) => {
            let next_after_seq = events.last().map(|e| e.seq_id as i64).unwrap_or(after_seq);
            (
                StatusCode::OK,
                Json(JobEventsResponse {
                    job_id,
                    events,
                    next_after_seq,
                }),
            )
                .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": format!("postgres error: {err}") })),
        )
            .into_response(),
    }
}

/// `GET /metrics` Prometheus text exposition endpoint covering all 7 RFC-004 derived metrics.
pub async fn prometheus_metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    let mut redis = state.redis.clone();
    let mut core_util_by_cap = BTreeMap::new();

    for cap in CapabilityClass::ALL {
        let members: Vec<String> = redis.smembers(core_pool(cap)).await.unwrap_or_default();
        let mut active_sum: u64 = 0;
        let mut max_sum: u64 = 0;
        for member in members {
            let Ok(worker_id) = Uuid::parse_str(&member) else {
                continue;
            };
            let has_lease: bool = redis.exists(core_lease(worker_id)).await.unwrap_or(false);
            if !has_lease {
                continue;
            }
            let meta: BTreeMap<String, String> = redis
                .hgetall(core_meta(worker_id))
                .await
                .unwrap_or_default();
            if meta.is_empty() {
                continue;
            }
            let active: u64 = meta
                .get("active_threads")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            let max_threads: u64 = meta
                .get("max_concurrent_threads")
                .and_then(|v| v.parse().ok())
                .unwrap_or(1)
                .max(1);
            active_sum = active_sum.saturating_add(active);
            max_sum = max_sum.saturating_add(max_threads);
        }
        let util = if max_sum == 0 {
            0.0
        } else {
            (active_sum as f64 / max_sum as f64).clamp(0.0, 1.0)
        };
        let _ = CapabilityClass::from_str(cap.as_str());
        core_util_by_cap.insert(cap, util);
    }

    let body = state.metrics.render_prometheus(&core_util_by_cap);
    (
        StatusCode::OK,
        [(CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
        body,
    )
}
