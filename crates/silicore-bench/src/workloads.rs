use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use redis::AsyncCommands;
use serde_json::Value;
use silicore_dag::CapabilityClass;
use silicore_kernel::planner::{PlannerConfig, compile_dag, submit_dag};
use silicore_kernel::worker::CorePricing;
use silicore_mem::{TELEMETRY_GLOBAL_STREAM, job_events, l3_artifact};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::baseline::run_baseline_workload;
use crate::mock_provider::MockProviderHandle;
use crate::report::{
    BaselineWorkloadMetrics, BenchmarkReport, HardwareProfile, LatencyPercentiles,
    SilicoreWorkloadMetrics, WorkloadDelta, WorkloadReport,
};
use crate::rubric::{
    b1_fixtures, b2_fixtures, b3_fixtures, score_b1, score_b2, score_b3, score_b4,
};
use crate::worker_pool::{BenchWorkerConfig, BenchWorkerHandle};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BenchMode {
    DeterministicMock,
    LiveApi,
}

impl BenchMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeterministicMock => "deterministic-mock",
            Self::LiveApi => "live-api",
        }
    }
}

impl FromStr for BenchMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "deterministic-mock" => Ok(Self::DeterministicMock),
            "live-api" => Ok(Self::LiveApi),
            other => Err(format!(
                "invalid --mode {other:?}; expected 'deterministic-mock' or 'live-api'"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkloadId {
    B1,
    B2,
    B3,
    B4,
}

impl WorkloadId {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::B1 => "B1",
            Self::B2 => "B2",
            Self::B3 => "B3",
            Self::B4 => "B4",
        }
    }
}

impl FromStr for WorkloadId {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "B1" => Ok(Self::B1),
            "B2" => Ok(Self::B2),
            "B3" => Ok(Self::B3),
            "B4" => Ok(Self::B4),
            other => Err(format!(
                "invalid workload id {other:?}; expected B1, B2, B3, or B4"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PricingPair {
    pub reasoning: CorePricing,
    pub fast: CorePricing,
}

#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub mode: BenchMode,
    pub trials: usize,
    pub workloads: Vec<WorkloadId>,
    pub kernel_url: String,
    pub redis_url: String,
    pub database_url: String,
    pub mcp_server_id: String,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    pub reasoning_model: String,
    pub fast_model: String,
    pub pricing: PricingPair,
}

fn compute_cost_usd(
    prompt_tokens: u64,
    cached_tokens: u64,
    completion_tokens: u64,
    pricing: &CorePricing,
) -> f64 {
    let cached = cached_tokens.min(prompt_tokens);
    let uncached = prompt_tokens.saturating_sub(cached);
    (uncached as f64 / 1_000_000.0) * pricing.input_usd_per_1m
        + (cached as f64 / 1_000_000.0) * pricing.cached_input_usd_per_1m
        + (completion_tokens as f64 / 1_000_000.0) * pricing.output_usd_per_1m
}

fn workload_goal_and_context(workload: WorkloadId) -> (String, BTreeMap<String, Value>) {
    let mut initial_context = BTreeMap::new();
    match workload {
        WorkloadId::B1 => {
            for doc in b1_fixtures() {
                let key = doc.id.clone();
                if let Ok(v) = serde_json::to_value(doc) {
                    initial_context.insert(key, v);
                }
            }
            (
                "[B1] Audit all 12 service dossiers, aggregate severity counts and total findings, and produce report.b1.".to_owned(),
                initial_context,
            )
        }
        WorkloadId::B2 => {
            let (_, fast_items) = b2_fixtures();
            for item in fast_items {
                let key = format!("fast.in.{}", item.id);
                if let Ok(v) = serde_json::to_value(item) {
                    initial_context.insert(key, v);
                }
            }
            (
                "[B2] Execute 8 slow MCP echo calls (2000-2350ms) and 8 compute extractions on a 4-slot pool and merge into report.b2.".to_owned(),
                initial_context,
            )
        }
        WorkloadId::B3 => {
            let (records, _) = b3_fixtures();
            for rec in records {
                let key = rec.id.clone();
                if let Ok(v) = serde_json::to_value(rec) {
                    initial_context.insert(key, v);
                }
            }
            (
                "[B3] Classify 16 telemetry records on fast_extract and synthesize 4 cohort decisions on reasoning.".to_owned(),
                initial_context,
            )
        }
        WorkloadId::B4 => (
            "[B4] Execute 6 parallel branches calling MCP echo and updating shared.audit_ledger with CAS coherence and chaos recovery.".to_owned(),
            initial_context,
        ),
    }
}

async fn resolve_git_commit() -> String {
    match std::process::Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
    {
        Ok(out) if out.status.success() => {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if s.is_empty() {
                "unknown".to_owned()
            } else {
                s
            }
        }
        _ => "unknown".to_owned(),
    }
}

async fn probe_redis_version(redis: &mut redis::aio::ConnectionManager) -> String {
    let raw: Result<String, _> = redis::cmd("INFO").arg("server").query_async(redis).await;
    if let Ok(text) = raw {
        for line in text.lines() {
            if let Some(ver) = line.strip_prefix("redis_version:") {
                return ver.trim().to_owned();
            }
        }
    }
    "unknown".to_owned()
}

async fn probe_pg_version(pg: &sqlx::PgPool) -> String {
    let res: Result<(String,), _> = sqlx::query_as("SHOW server_version").fetch_one(pg).await;
    res.map(|(v,)| v.split_whitespace().next().unwrap_or(&v).to_owned())
        .unwrap_or_else(|_| "unknown".to_owned())
}

async fn read_artifact_json(
    redis: &mut redis::aio::ConnectionManager,
    pg: &sqlx::PgPool,
    job_id: Uuid,
    key: &str,
) -> Option<Value> {
    let raw_l3: Option<String> = redis
        .hget(l3_artifact(job_id, key), "payload")
        .await
        .ok()
        .flatten();
    if let Some(raw) = raw_l3
        && !raw.is_empty()
        && let Ok(v) = serde_json::from_str::<Value>(&raw)
    {
        return Some(v);
    }
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT payload FROM silicore_artifacts WHERE job_id = $1 AND artifact_key = $2 ORDER BY version DESC LIMIT 1",
    )
    .bind(job_id)
    .bind(key)
    .fetch_optional(pg)
    .await
    .ok()
    .flatten();
    row.and_then(|(raw,)| serde_json::from_str::<Value>(&raw).ok())
}

async fn scrape_prompt_cache_hit_ratio(http: &reqwest::Client, kernel_url: &str) -> f64 {
    let Ok(resp) = http
        .get(format!("{kernel_url}/metrics"))
        .timeout(Duration::from_secs(3))
        .send()
        .await
    else {
        return 0.0;
    };
    let Ok(body) = resp.text().await else {
        return 0.0;
    };
    for line in body.lines() {
        if let Some(val) = line.strip_prefix("silicore_prompt_cache_hit_ratio ")
            && let Ok(parsed) = val.trim().parse::<f64>()
        {
            return parsed;
        }
    }
    0.0
}

#[derive(Default)]
struct JobTelemetrySummary {
    cas_conflicts: u64,
    core_utilization_during_io: Option<f64>,
    core_evicted_seen: bool,
}

type XRangeEntries = Vec<(String, Vec<(String, String)>)>;

async fn analyze_job_telemetry(
    redis: &mut redis::aio::ConnectionManager,
    job_id: Uuid,
    victim_worker_id: Option<Uuid>,
    pool_slots: usize,
) -> JobTelemetrySummary {
    let mut summary = JobTelemetrySummary::default();

    let raw_job: Result<XRangeEntries, _> = redis::cmd("XRANGE")
        .arg(job_events(job_id))
        .arg("-")
        .arg("+")
        .query_async(redis)
        .await;

    let mut transitions: Vec<(u64, String, String)> = Vec::new();
    if let Ok(entries) = raw_job {
        for (_id, fields) in entries {
            let Some((_, json_str)) = fields.iter().find(|(k, _)| k == "event") else {
                continue;
            };
            let Ok(ev) = serde_json::from_str::<Value>(json_str) else {
                continue;
            };
            let ev_type = ev.get("event_type").and_then(Value::as_str).unwrap_or("");
            if ev_type == "L3_CAS_CONFLICT" {
                summary.cas_conflicts += 1;
            }
            if matches!(ev_type, "TASK_STATE_CHANGED" | "TASK_DISPATCHED") {
                let ts = ev.get("timestamp_ms").and_then(Value::as_u64).unwrap_or(0);
                let from = ev
                    .get("payload")
                    .and_then(|p| p.get("from_state"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let to = ev
                    .get("payload")
                    .and_then(|p| p.get("to_state"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                transitions.push((ts, from, to));
            }
        }
    }

    if !transitions.is_empty() && pool_slots > 0 {
        transitions.sort_by_key(|(ts, _, _)| *ts);
        let mut running = 0isize;
        let mut suspended = 0isize;
        let mut total_io_ms = 0f64;
        let mut busy_slot_ms = 0f64;
        let mut prev_ts = transitions[0].0;

        for (ts, from, to) in &transitions {
            let dt = ts.saturating_sub(prev_ts) as f64;
            if dt > 0.0 && suspended > 0 {
                total_io_ms += dt;
                let active_frac =
                    (running.max(0) as usize).min(pool_slots) as f64 / pool_slots as f64;
                busy_slot_ms += active_frac * dt;
            }
            if from == "RUNNING" {
                running -= 1;
            }
            if to == "RUNNING" {
                running += 1;
            }
            if from == "SUSPENDED_IO" {
                suspended -= 1;
            }
            if to == "SUSPENDED_IO" {
                suspended += 1;
            }
            prev_ts = *ts;
        }
        if total_io_ms > 0.0 {
            summary.core_utilization_during_io = Some((busy_slot_ms / total_io_ms).clamp(0.0, 1.0));
        }
    }

    if let Some(victim_id) = victim_worker_id {
        let victim_str = victim_id.to_string();
        let raw_global: Result<XRangeEntries, _> = redis::cmd("XRANGE")
            .arg(TELEMETRY_GLOBAL_STREAM)
            .arg("-")
            .arg("+")
            .query_async(redis)
            .await;
        if let Ok(entries) = raw_global {
            for (_id, fields) in entries {
                let Some((_, json_str)) = fields.iter().find(|(k, _)| k == "event") else {
                    continue;
                };
                let Ok(ev) = serde_json::from_str::<Value>(json_str) else {
                    continue;
                };
                if ev.get("event_type").and_then(Value::as_str) == Some("CORE_EVICTED")
                    && ev.get("worker_id").and_then(Value::as_str) == Some(victim_str.as_str())
                {
                    summary.core_evicted_seen = true;
                    break;
                }
            }
        }
    }

    summary
}

/// Runs the requested benchmark workloads against `silicore` and the transparent Manager-LLM baseline.
pub async fn run_benchmark(cfg: &BenchConfig) -> Result<BenchmarkReport, String> {
    if cfg.mode == BenchMode::LiveApi && cfg.trials < 10 {
        eprintln!(
            "WARNING: RFC-004 §4.1 recommends --trials >= 10 in live-api mode (running with {})",
            cfg.trials
        );
    }

    let kernel_url = cfg.kernel_url.trim_end_matches('/').to_owned();
    let http = reqwest::Client::new();

    // Verify kernel reachability.
    let health = http
        .get(format!("{kernel_url}/healthz"))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .map_err(|e| format!("kernel /healthz unreachable at {kernel_url}: {e}"))?;
    if !health.status().is_success() {
        return Err(format!("kernel /healthz returned {}", health.status()));
    }

    let redis_client =
        redis::Client::open(cfg.redis_url.as_str()).map_err(|e| format!("redis URL error: {e}"))?;
    let mut redis = redis::aio::ConnectionManager::new(redis_client)
        .await
        .map_err(|e| format!("redis connect failed: {e}"))?;
    let pg = PgPoolOptions::new()
        .max_connections(4)
        .connect(&cfg.database_url)
        .await
        .map_err(|e| format!("postgres connect failed: {e}"))?;

    let mock_server = match cfg.mode {
        BenchMode::DeterministicMock => Some(
            MockProviderHandle::spawn(cfg.reasoning_model.clone(), cfg.mcp_server_id.clone())
                .await?,
        ),
        BenchMode::LiveApi => None,
    };

    let base_url = match (&mock_server, &cfg.base_url) {
        (Some(m), _) => m.base_url.clone(),
        (None, Some(u)) => u.trim_end_matches('/').to_owned(),
        (None, None) => return Err("--base-url is required in live-api mode".to_owned()),
    };

    let hardware_profile = HardwareProfile {
        os: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        kernel_cores: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        redis_version: probe_redis_version(&mut redis).await,
        postgres_version: probe_pg_version(&pg).await,
    };

    let mut workload_reports = Vec::with_capacity(cfg.workloads.len());

    for &workload in &cfg.workloads {
        let mut sil_times = Vec::with_capacity(cfg.trials);
        let mut sil_planner_tokens = Vec::with_capacity(cfg.trials);
        let mut sil_total_tokens = Vec::with_capacity(cfg.trials);
        let mut sil_costs = Vec::with_capacity(cfg.trials);
        let mut sil_scores = Vec::with_capacity(cfg.trials);
        let mut sil_cas_conflicts = 0u64;
        let mut sil_io_utils = Vec::new();
        let mut sil_silent_overwrites = 0u64;
        let mut sil_core_evicted_any = false;
        let mut sil_routing_tokens_max = 0u64;

        let mut base_times = Vec::with_capacity(cfg.trials);
        let mut base_routing_tokens = Vec::with_capacity(cfg.trials);
        let mut base_total_tokens = Vec::with_capacity(cfg.trials);
        let mut base_costs = Vec::with_capacity(cfg.trials);
        let mut base_scores = Vec::with_capacity(cfg.trials);

        let (goal, initial_context) = workload_goal_and_context(workload);

        for _trial in 0..cfg.trials {
            if let Some(m) = &mock_server {
                m.reset_trial_chaos();
            }

            // 1. Run Silicore trial with isolated worker pool matching workload spec.
            // Pre-register long-lived core pools before starting the job timer (while keeping
            // one-shot DAG planner compilation strictly inside `planner_start` per RFC-004 §4.1).
            let mut workers = Vec::new();
            let mut victim_worker_id = None;

            match workload {
                WorkloadId::B1 => {
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.fast_model.clone(),
                            capability: CapabilityClass::FastExtract,
                            threads: 12,
                            pricing: cfg.pricing.fast.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.reasoning_model.clone(),
                            capability: CapabilityClass::Reasoning,
                            threads: 2,
                            pricing: cfg.pricing.reasoning.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );
                }
                WorkloadId::B2 => {
                    // Fixed 4-slot pool matching RFC-004 §4.3.
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.fast_model.clone(),
                            capability: CapabilityClass::FastExtract,
                            threads: 4,
                            pricing: cfg.pricing.fast.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );
                }
                WorkloadId::B3 => {
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.fast_model.clone(),
                            capability: CapabilityClass::FastExtract,
                            threads: 8,
                            pricing: cfg.pricing.fast.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.reasoning_model.clone(),
                            capability: CapabilityClass::Reasoning,
                            threads: 4,
                            pricing: cfg.pricing.reasoning.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );
                }
                WorkloadId::B4 => {}
            }

            let planner_start = Instant::now();
            let plan_cfg = PlannerConfig {
                goal: goal.clone(),
                kernel_url: kernel_url.clone(),
                base_url: base_url.clone(),
                api_key: cfg.api_key.clone(),
                model_id: cfg.reasoning_model.clone(),
                max_tokens: 500_000,
                max_wall_time_ms: 120_000,
                max_cost_usd: 10.0,
                initial_context: initial_context.clone(),
                skip_discovery: true,
                request_timeout_ms: 60_000,
            };
            let planned = compile_dag(&http, &plan_cfg)
                .await
                .map_err(|e| format!("{}: planner failed: {e}", workload.as_str()))?;
            let planner_cost = compute_cost_usd(
                planned.prompt_tokens,
                planned.cached_tokens,
                planned.completion_tokens,
                &cfg.pricing.reasoning,
            );

            match workload {
                WorkloadId::B1 | WorkloadId::B2 | WorkloadId::B3 => {}
                WorkloadId::B4 => {
                    let claimed = Arc::new(Notify::new());
                    let victim = BenchWorkerHandle::spawn(BenchWorkerConfig {
                        kernel_url: kernel_url.clone(),
                        base_url: base_url.clone(),
                        api_key: cfg.api_key.clone(),
                        provider: cfg.mode.as_str().to_owned(),
                        model_id: cfg.fast_model.clone(),
                        capability: CapabilityClass::FastExtract,
                        threads: 1,
                        pricing: cfg.pricing.fast.clone(),
                        strict_json_schema: true,
                        request_timeout_ms: 30_000,
                        chaos_kill_on_claim: Some(Arc::clone(&claimed)),
                    })
                    .await?;
                    victim_worker_id = Some(victim.worker_id);
                    let killed_handle = victim;

                    let job_id = planned.dag.job_id;
                    submit_dag(&http, &kernel_url, &planned.dag)
                        .await
                        .map_err(|e| format!("B4 submit failed: {e}"))?;

                    // Wait deterministically until victim worker claims 1 RUNNING task and crashes.
                    let _ = tokio::time::timeout(Duration::from_secs(5), claimed.notified()).await;

                    // Spawn healthy peers to complete remaining branches & reclaim victim's orphan.
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.fast_model.clone(),
                            capability: CapabilityClass::FastExtract,
                            threads: 6,
                            pricing: cfg.pricing.fast.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );
                    workers.push(
                        BenchWorkerHandle::spawn(BenchWorkerConfig {
                            kernel_url: kernel_url.clone(),
                            base_url: base_url.clone(),
                            api_key: cfg.api_key.clone(),
                            provider: cfg.mode.as_str().to_owned(),
                            model_id: cfg.reasoning_model.clone(),
                            capability: CapabilityClass::Reasoning,
                            threads: 2,
                            pricing: cfg.pricing.reasoning.clone(),
                            strict_json_schema: true,
                            request_timeout_ms: 30_000,
                            chaos_kill_on_claim: None,
                        })
                        .await?,
                    );

                    // Poll job completion for B4 (already submitted above).
                    let job_body = poll_job(&http, &kernel_url, job_id).await?;
                    let wall_ms =
                        u64::try_from(planner_start.elapsed().as_millis()).unwrap_or(u64::MAX);
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let job_tokens = job_body
                        .get("tokens_used")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let job_cost = job_body
                        .get("cost_usd")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0);
                    let routing_tok = job_body
                        .get("routing_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);

                    sil_times.push(wall_ms);
                    sil_planner_tokens.push(planned.planner_tokens as f64);
                    sil_total_tokens.push((planned.planner_tokens + job_tokens) as f64);
                    sil_costs.push(planner_cost + job_cost);
                    sil_routing_tokens_max = sil_routing_tokens_max.max(routing_tok);

                    let tel = analyze_job_telemetry(&mut redis, job_id, victim_worker_id, 6).await;
                    sil_cas_conflicts += tel.cas_conflicts;
                    sil_core_evicted_any |= tel.core_evicted_seen;

                    let final_val = read_artifact_json(&mut redis, &pg, job_id, "report.b4")
                        .await
                        .unwrap_or(Value::Null);
                    let (score, matched) = score_b4(&final_val);
                    sil_scores.push(score);
                    sil_silent_overwrites += 6u64.saturating_sub(matched as u64);

                    killed_handle.finish_killed().await;
                    for w in workers {
                        w.shutdown().await;
                    }

                    // Run Baseline trial for B4.
                    let base_res = run_baseline_workload(
                        &http,
                        workload,
                        &base_url,
                        cfg.api_key.as_deref(),
                        &cfg.reasoning_model,
                        &cfg.pricing.reasoning,
                        &cfg.mcp_server_id,
                        &goal,
                    )
                    .await?;
                    base_times.push(base_res.wall_time_ms);
                    base_routing_tokens.push(base_res.routing_tokens as f64);
                    base_total_tokens.push(base_res.total_tokens as f64);
                    base_costs.push(base_res.cost_usd);
                    let (b_score, _) = score_b4(&base_res.final_output);
                    base_scores.push(b_score);
                    continue;
                }
            }

            let job_id = planned.dag.job_id;
            submit_dag(&http, &kernel_url, &planned.dag)
                .await
                .map_err(|e| format!("{}: submit failed: {e}", workload.as_str()))?;

            let job_body = poll_job(&http, &kernel_url, job_id).await?;
            let wall_ms = u64::try_from(planner_start.elapsed().as_millis()).unwrap_or(u64::MAX);
            tokio::time::sleep(Duration::from_millis(150)).await;
            let job_tokens = job_body
                .get("tokens_used")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let job_cost = job_body
                .get("cost_usd")
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            let routing_tok = job_body
                .get("routing_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);

            sil_times.push(wall_ms);
            sil_planner_tokens.push(planned.planner_tokens as f64);
            sil_total_tokens.push((planned.planner_tokens + job_tokens) as f64);
            sil_costs.push(planner_cost + job_cost);
            sil_routing_tokens_max = sil_routing_tokens_max.max(routing_tok);

            let pool_slots = if workload == WorkloadId::B2 { 4 } else { 12 };
            let tel = analyze_job_telemetry(&mut redis, job_id, victim_worker_id, pool_slots).await;
            sil_cas_conflicts += tel.cas_conflicts;
            if let Some(u) = tel.core_utilization_during_io {
                sil_io_utils.push(u);
            }

            let score = match workload {
                WorkloadId::B1 => {
                    let v = read_artifact_json(&mut redis, &pg, job_id, "report.b1")
                        .await
                        .unwrap_or(Value::Null);
                    score_b1(&v)
                }
                WorkloadId::B2 => {
                    let v = read_artifact_json(&mut redis, &pg, job_id, "report.b2")
                        .await
                        .unwrap_or(Value::Null);
                    score_b2(&v)
                }
                WorkloadId::B3 => {
                    let mut classifications = serde_json::Map::new();
                    let mut decisions = serde_json::Map::new();
                    for c in 1..=4 {
                        let key = format!("decision.cohort_{c}");
                        if let Some(v) = read_artifact_json(&mut redis, &pg, job_id, &key).await {
                            if let Some(cohort) = v.get("cohort").and_then(Value::as_str)
                                && let Some(dec) = v.get("decision").and_then(Value::as_str)
                            {
                                decisions.insert(cohort.to_owned(), Value::String(dec.to_owned()));
                            }
                            if let Some(cls) = v.get("classifications").and_then(Value::as_object) {
                                for (k, val) in cls {
                                    classifications.insert(k.clone(), val.clone());
                                }
                            }
                        }
                    }
                    score_b3(&serde_json::json!({
                        "classifications": classifications,
                        "decisions": decisions,
                    }))
                }
                WorkloadId::B4 => unreachable!(),
            };
            sil_scores.push(score);

            for w in workers {
                w.shutdown().await;
            }

            // 2. Run transparent Manager-LLM baseline trial.
            let base_res = run_baseline_workload(
                &http,
                workload,
                &base_url,
                cfg.api_key.as_deref(),
                &cfg.reasoning_model,
                &cfg.pricing.reasoning,
                &cfg.mcp_server_id,
                &goal,
            )
            .await?;
            base_times.push(base_res.wall_time_ms);
            base_routing_tokens.push(base_res.routing_tokens as f64);
            base_total_tokens.push(base_res.total_tokens as f64);
            base_costs.push(base_res.cost_usd);
            let b_score = match workload {
                WorkloadId::B1 => score_b1(&base_res.final_output),
                WorkloadId::B2 => score_b2(&base_res.final_output),
                WorkloadId::B3 => score_b3(&base_res.final_output),
                WorkloadId::B4 => score_b4(&base_res.final_output).0,
            };
            base_scores.push(b_score);
        }

        let prompt_cache_hit_ratio = scrape_prompt_cache_hit_ratio(&http, &kernel_url).await;
        let sil_metrics = SilicoreWorkloadMetrics {
            wall_time_ms: LatencyPercentiles::from_samples(&sil_times),
            planner_tokens_mean: mean(&sil_planner_tokens),
            routing_tokens_mean: sil_routing_tokens_max,
            total_tokens_mean: mean(&sil_total_tokens),
            cost_usd_mean: mean(&sil_costs),
            prompt_cache_hit_ratio,
            cas_conflicts_total: sil_cas_conflicts,
            core_utilization_during_io: (workload == WorkloadId::B2).then(|| mean(&sil_io_utils)),
            silent_overwrites_total: (workload == WorkloadId::B4).then_some(sil_silent_overwrites),
            core_evicted_seen: (workload == WorkloadId::B4).then_some(sil_core_evicted_any),
            rubric_accuracy: mean(&sil_scores),
        };
        let base_metrics = BaselineWorkloadMetrics {
            wall_time_ms: LatencyPercentiles::from_samples(&base_times),
            routing_tokens_mean: mean(&base_routing_tokens),
            total_tokens_mean: mean(&base_total_tokens),
            cost_usd_mean: mean(&base_costs),
            rubric_accuracy: mean(&base_scores),
        };
        let delta = WorkloadDelta::compute(&sil_metrics, &base_metrics);
        workload_reports.push(WorkloadReport {
            workload_id: workload.as_str().to_owned(),
            silicore: sil_metrics,
            baseline: base_metrics,
            delta,
        });
    }

    if let Some(m) = mock_server {
        m.shutdown();
    }

    Ok(BenchmarkReport {
        run_id: Uuid::now_v7().to_string(),
        silicore_commit: resolve_git_commit().await,
        mode: cfg.mode.as_str().to_owned(),
        trials_per_workload: cfg.trials,
        hardware_profile,
        workloads: workload_reports,
    })
}

async fn poll_job(http: &reqwest::Client, kernel_url: &str, job_id: Uuid) -> Result<Value, String> {
    let url = format!("{kernel_url}/v1/jobs/{job_id}");
    for _ in 0..400 {
        let resp = http
            .get(&url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .map_err(|e| format!("poll job {job_id} failed: {e}"))?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| format!("decode job {job_id} failed: {e}"))?;
        match body.get("status").and_then(Value::as_str) {
            Some("COMPLETED") => return Ok(body),
            Some("FAILED") | Some("CANCELLED") => {
                return Err(format!("job {job_id} terminated abnormally: {body}"));
            }
            _ => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    Err(format!("timed out waiting for job {job_id}"))
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}
