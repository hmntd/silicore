use std::collections::{BTreeMap, HashSet, VecDeque};
use std::str::FromStr;
use std::time::{Duration, Instant};

use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use silicore_dag::{CapabilityClass, TaskNode, TaskState};
use silicore_mem::{
    ACTIVE_JOBS_KEY, IO_DEADLINES_KEY, RETRY_QUEUE_KEY, assemble_l1_frame_with_report,
    core_affinity, core_inbox, core_lease, core_meta, core_pool, core_running, job_children,
    job_meta, job_nodes, run_queue, task_state,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::io_barrier::{claim_suspended_io, cleanup_task_io_state};
use crate::state::{AppState, now_ms};
use crate::telemetry::{
    EventCategory, EventType, Severity, TelemetryDraft, new_span_id, new_trace_id, sanitize_key,
};
use crate::worker::ExecutionErrorCode;

const EPOCH_BASE_MS: u64 = 1_700_000_000_000;
const MAX_AGE_SPAN_MS: u64 = 10_000_000_000_000; // ~317 years

/// Atomically verifies the selected core's lease and pool membership before committing
/// task dispatch, preventing TOCTOU races against `reap_dead_cores_once`.
const DISPATCH_COMMIT_LUA: &str = r#"-- KEYS[1]: core_lease
-- KEYS[2]: core_pool
-- KEYS[3]: task_state
-- KEYS[4]: core_running
-- KEYS[5]: core_meta
-- KEYS[6]: core_affinity
-- KEYS[7]: core_inbox
-- ARGV[1]: worker_id
-- ARGV[2]: member ("{job_id}:{task_id}")
-- ARGV[3]: job_id
-- ARGV[4]: attempt
-- ARGV[5]: started_at_ms
-- ARGV[6]: task_span_id
-- ARGV[7]: read_versions_json
-- ARGV[8]: expected_write_versions_json
-- ARGV[9]: frame_json
if redis.call("EXISTS", KEYS[1]) ~= 1 or redis.call("SISMEMBER", KEYS[2], ARGV[1]) ~= 1 then
    return 0
end
redis.call("HSET", KEYS[3],
    "state", "RUNNING",
    "attempt", ARGV[4],
    "resuming", "0",
    "worker_id", ARGV[1],
    "started_at_ms", ARGV[5],
    "task_span_id", ARGV[6],
    "read_versions_json", ARGV[7],
    "expected_write_versions_json", ARGV[8]
)
redis.call("SADD", KEYS[4], ARGV[2])
redis.call("HINCRBY", KEYS[5], "active_threads", 1)
redis.call("LPUSH", KEYS[6], ARGV[3])
redis.call("LTRIM", KEYS[6], 0, 15)
redis.call("RPUSH", KEYS[7], ARGV[9])
return 1"#;

/// Atomically verifies lease expiry, captures `core_running` members, removes the worker
/// from its pool, and deletes its Redis state keys.
/// Returns `{"0"}` if the core is still alive, or `{"1", ...running_members}` if reaped.
const REAP_CORE_LUA: &str = r#"-- KEYS[1]: core_lease
-- KEYS[2]: core_pool
-- KEYS[3]: core_meta
-- KEYS[4]: core_affinity
-- KEYS[5]: core_inbox
-- KEYS[6]: core_running
-- ARGV[1]: worker_id
if redis.call("EXISTS", KEYS[1]) == 1 then
    return { "0" }
end
local running = redis.call("SMEMBERS", KEYS[6])
redis.call("SREM", KEYS[2], ARGV[1])
redis.call("DEL", KEYS[3], KEYS[4], KEYS[5], KEYS[6])
local res = { "1" }
for _, m in ipairs(running) do
    table.insert(res, m)
end
return res"#;

/// Computes a Redis ZSET score that preserves exact priority order and millisecond FIFO
/// tie-breaking inside an IEEE-754 `f64` (53-bit significand).
pub fn runq_score(priority: u8, ready_ts_ms: u64) -> f64 {
    let offset = ready_ts_ms
        .saturating_sub(EPOCH_BASE_MS)
        .min(MAX_AGE_SPAN_MS);
    let fifo_bonus = MAX_AGE_SPAN_MS - offset;
    (priority as f64) * (MAX_AGE_SPAN_MS as f64) + (fifo_bonus as f64)
}

/// Computes exponential retry backoff: `backoff_ms * 2^(attempt - 1)`.
pub fn compute_backoff_ms(backoff_ms: u64, attempt: u32) -> u64 {
    let exp = attempt.saturating_sub(1).min(30);
    backoff_ms.saturating_mul(1u64 << exp)
}

/// Returns the escalated `CapabilityClass` if the task should promote pools on retry (`RFC-001 §3.3`).
pub fn should_escalate_capability(
    attempt: u32,
    error_code: Option<ExecutionErrorCode>,
    escalate_to: Option<CapabilityClass>,
) -> Option<CapabilityClass> {
    if attempt >= 2
        && matches!(
            error_code,
            Some(ExecutionErrorCode::SchemaViolation | ExecutionErrorCode::ModelRefusal)
        )
    {
        escalate_to
    } else {
        None
    }
}

/// Candidate worker core inspected during cache-affinity dispatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreCandidate {
    pub worker_id: Uuid,
    pub active_threads: u16,
    pub max_concurrent_threads: u16,
    pub drain_mode: bool,
    pub max_l1_tokens: u32,
    pub reserved_output_tokens: u32,
    pub affinity_jobs: Vec<Uuid>,
}

/// Selects the best eligible core for `job_id`:
/// 1. Excludes draining or saturated cores.
/// 2. Prefers cores whose recent affinity list contains `job_id`.
/// 3. Tie-breaks by lowest load ratio (`active_threads / max_concurrent_threads`), then `worker_id`.
pub fn select_core_for_job(candidates: &[CoreCandidate], job_id: Uuid) -> Option<Uuid> {
    candidates
        .iter()
        .filter(|c| !c.drain_mode && c.active_threads < c.max_concurrent_threads)
        .min_by(|a, b| {
            let a_hit = a.affinity_jobs.contains(&job_id);
            let b_hit = b.affinity_jobs.contains(&job_id);
            // Affinity hit sorts first (true > false reversed).
            b_hit
                .cmp(&a_hit)
                .then_with(|| {
                    let a_ratio =
                        f64::from(a.active_threads) / f64::from(a.max_concurrent_threads.max(1));
                    let b_ratio =
                        f64::from(b.active_threads) / f64::from(b.max_concurrent_threads.max(1));
                    a_ratio.total_cmp(&b_ratio)
                })
                .then_with(|| a.worker_id.cmp(&b.worker_id))
        })
        .map(|c| c.worker_id)
}

/// Formats a queue/tracking member `"{job_id}:{task_id}"`.
pub fn task_member(job_id: Uuid, task_id: &str) -> String {
    format!("{job_id}:{task_id}")
}

/// Parses a `"{job_id}:{task_id}"` member back into `(Uuid, String)`.
pub fn parse_task_member(member: &str) -> Option<(Uuid, String)> {
    let (job_str, task_id) = member.split_once(':')?;
    let job_id = Uuid::parse_str(job_str).ok()?;
    if task_id.is_empty() {
        return None;
    }
    Some((job_id, task_id.to_owned()))
}

const RELEASE_CORE_SLOT_LUA: &str = r#"
local removed = redis.call("SREM", KEYS[1], ARGV[1])
if removed == 1 then
    local active = tonumber(redis.call("HGET", KEYS[2], "active_threads") or "0")
    if active > 0 then
        redis.call("HSET", KEYS[2], "active_threads", active - 1)
    else
        redis.call("HSET", KEYS[2], "active_threads", 0)
    end
end
return removed
"#;

/// Idempotently removes `"{job_id}:{task_id}"` from `core:{worker_id}:running` and decrements
/// `active_threads` (clamped at 0).
pub async fn release_core_slot(
    redis: &mut ConnectionManager,
    worker_id: Uuid,
    job_id: Uuid,
    task_id: &str,
) -> Result<bool, redis::RedisError> {
    let script = redis::Script::new(RELEASE_CORE_SLOT_LUA);
    let removed: i64 = script
        .key(core_running(worker_id))
        .key(core_meta(worker_id))
        .arg(task_member(job_id, task_id))
        .invoke_async(redis)
        .await?;
    Ok(removed == 1)
}

pub async fn load_task_node(
    redis: &mut ConnectionManager,
    job_id: Uuid,
    task_id: &str,
) -> Result<Option<TaskNode>, String> {
    let raw: Option<String> = redis
        .hget(job_nodes(job_id), task_id)
        .await
        .map_err(|e| e.to_string())?;
    raw.map(|json| serde_json::from_str(&json).map_err(|e| e.to_string()))
        .transpose()
}

/// Spawns the dispatch loop, dead-core lease reaper, retry/timeout sweeper, and `SUSPENDED_IO`
/// timeout sweeper (`1000 ms` default interval per `RFC-003 §5.4`).
pub fn spawn_background_tasks(
    state: AppState,
    shutdown: watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    vec![
        tokio::spawn(run_dispatch_loop(state.clone(), shutdown.clone())),
        tokio::spawn(run_reaper_loop(state.clone(), shutdown.clone())),
        tokio::spawn(run_sweeper_loop(state.clone(), shutdown.clone())),
        tokio::spawn(run_io_timeout_sweeper_loop(state.clone(), shutdown.clone())),
        tokio::spawn(crate::archiver::run_archiver_loop(state, shutdown)),
    ]
}

async fn run_io_timeout_sweeper_loop(state: AppState, mut shutdown: watch::Receiver<bool>) {
    let interval = Duration::from_millis(state.config.io_sweeper_interval_ms);
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            () = tokio::time::sleep(interval) => {
                if let Err(err) = sweep_suspended_io_timeouts_once(&state).await {
                    warn!(error = %err, "sweep_suspended_io_timeouts_once failed");
                }
            }
        }
    }
    debug!("SUSPENDED_IO timeout sweeper loop exited");
}

async fn run_dispatch_loop(state: AppState, mut shutdown: watch::Receiver<bool>) {
    let poll = Duration::from_millis(state.config.dispatch_poll_ms);
    loop {
        if let Err(err) = dispatch_once(&state).await {
            warn!(error = %err, "dispatch_once failed");
        }
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            () = state.dispatch_notify.notified() => {}
            () = tokio::time::sleep(poll) => {}
        }
    }
    debug!("dispatch loop exited");
}

async fn run_reaper_loop(state: AppState, mut shutdown: watch::Receiver<bool>) {
    let interval = Duration::from_millis(state.config.reaper_interval_ms);
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            () = tokio::time::sleep(interval) => {
                if let Err(err) = reap_dead_cores_once(&state).await {
                    warn!(error = %err, "reap_dead_cores_once failed");
                }
            }
        }
    }
    debug!("reaper loop exited");
}

async fn run_sweeper_loop(state: AppState, mut shutdown: watch::Receiver<bool>) {
    let interval = Duration::from_millis(state.config.sweeper_interval_ms);
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            () = tokio::time::sleep(interval) => {
                if let Err(err) = sweep_retries_and_timeouts_once(&state).await {
                    warn!(error = %err, "sweep_retries_and_timeouts_once failed");
                }
            }
        }
    }
    debug!("sweeper loop exited");
}

async fn load_eligible_cores(
    redis: &mut ConnectionManager,
    capability: CapabilityClass,
) -> Result<Vec<CoreCandidate>, String> {
    let members: Vec<String> = redis
        .smembers(core_pool(capability))
        .await
        .map_err(|e| e.to_string())?;
    let mut candidates = Vec::new();

    for member in members {
        let Ok(worker_id) = Uuid::parse_str(&member) else {
            continue;
        };
        let has_lease: bool = redis
            .exists(core_lease(worker_id))
            .await
            .map_err(|e| e.to_string())?;
        if !has_lease {
            continue;
        }
        let meta: BTreeMap<String, String> = redis
            .hgetall(core_meta(worker_id))
            .await
            .map_err(|e| e.to_string())?;
        if meta.is_empty() {
            continue;
        }
        let drain_mode = meta
            .get("drain_mode")
            .map(|v| v == "true" || v == "1")
            .unwrap_or(false);
        let active_threads: u16 = meta
            .get("active_threads")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let max_concurrent_threads: u16 = meta
            .get("max_concurrent_threads")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1);
        let max_l1_tokens: u32 = meta
            .get("max_l1_tokens")
            .and_then(|v| v.parse().ok())
            .unwrap_or(32_768);
        let reserved_output_tokens: u32 = meta
            .get("reserved_output_tokens")
            .and_then(|v| v.parse().ok())
            .unwrap_or(4096);

        if drain_mode || active_threads >= max_concurrent_threads {
            continue;
        }

        let affinity_raw: Vec<String> = redis
            .lrange(core_affinity(worker_id), 0, 15)
            .await
            .map_err(|e| e.to_string())?;
        let affinity_jobs = affinity_raw
            .into_iter()
            .filter_map(|s| Uuid::parse_str(&s).ok())
            .collect();

        candidates.push(CoreCandidate {
            worker_id,
            active_threads,
            max_concurrent_threads,
            drain_mode,
            max_l1_tokens,
            reserved_output_tokens,
            affinity_jobs,
        });
    }

    Ok(candidates)
}

/// Runs a single pass of the zero-token scheduler dispatch loop across all capability pools.
pub async fn dispatch_once(state: &AppState) -> Result<(), String> {
    let mut redis = state.redis.clone();

    for capability in CapabilityClass::ALL {
        let runq_key = run_queue(capability);

        loop {
            let candidates = load_eligible_cores(&mut redis, capability).await?;
            if candidates.is_empty() {
                break;
            }

            let top: Vec<String> = redis
                .zrevrange(&runq_key, 0, 0)
                .await
                .map_err(|e| e.to_string())?;
            let Some(member) = top.into_iter().next() else {
                break;
            };

            let Some((job_id, task_id)) = parse_task_member(&member) else {
                let _: i64 = redis.zrem(&runq_key, &member).await.unwrap_or(0);
                continue;
            };

            let tkey = task_state(job_id, &task_id);
            let tmeta: BTreeMap<String, String> =
                redis.hgetall(&tkey).await.map_err(|e| e.to_string())?;
            let current_state = tmeta.get("state").and_then(|s| TaskState::from_str(s).ok());
            if current_state != Some(TaskState::Ready) {
                let _: i64 = redis.zrem(&runq_key, &member).await.unwrap_or(0);
                continue;
            }

            let Some(worker_id) = select_core_for_job(&candidates, job_id) else {
                break;
            };
            let chosen = candidates
                .iter()
                .find(|c| c.worker_id == worker_id)
                .expect("selected core must exist in candidates");

            let removed: i64 = redis
                .zrem(&runq_key, &member)
                .await
                .map_err(|e| e.to_string())?;
            if removed == 0 {
                continue;
            }

            let Some(task_node) = load_task_node(&mut redis, job_id, &task_id).await? else {
                warn!(%job_id, %task_id, "missing serialized TaskNode during dispatch");
                continue;
            };

            let prev_attempt: u32 = tmeta
                .get("attempt")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            let resuming = tmeta.get("resuming").map(String::as_str) == Some("1");
            // Never burn a retry attempt when resuming from SUSPENDED_IO.
            let attempt = if resuming {
                prev_attempt.max(1)
            } else {
                cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task_id).await;
                prev_attempt + 1
            };

            let dispatch_start = Instant::now();
            let mcp_cfg = state.mcp.config_snapshot().await;
            let l1_start = Instant::now();
            let report = match assemble_l1_frame_with_report(
                &mut redis,
                &state.pg,
                job_id,
                &task_node,
                attempt,
                chosen.max_l1_tokens,
                chosen.reserved_output_tokens,
                mcp_cfg.as_ref(),
            )
            .await
            {
                Ok(report) => report,
                Err(err) => {
                    state.metrics.record_l1_assemble(l1_start.elapsed());
                    warn!(%job_id, %task_id, error = %err, "L1 assembly failed; failing task");
                    cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task_id).await;
                    handle_task_failure(
                        state,
                        job_id,
                        &task_id,
                        attempt,
                        false,
                        None,
                        &err.to_string(),
                    )
                    .await?;
                    continue;
                }
            };
            let l1_elapsed = l1_start.elapsed();
            state.metrics.record_l1_assemble(l1_elapsed);
            state.metrics.record_l3_reads(report.l3_read_count as u64);
            state
                .metrics
                .record_ram_page_ins(report.paged_in_keys.len() as u64);
            let frame = report.frame;

            let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(job_id);
            let task_span_id = state.telemetry.begin_task_span(job_id, &task_id);

            let read_versions_json =
                serde_json::to_string(&frame.read_versions).map_err(|e| e.to_string())?;
            let expected_write_versions_json =
                serde_json::to_string(&frame.expected_write_versions).map_err(|e| e.to_string())?;
            let frame_json = serde_json::to_string(&frame).map_err(|e| e.to_string())?;
            let started_at_ms = now_ms();

            let committed: i64 = redis::Script::new(DISPATCH_COMMIT_LUA)
                .key(core_lease(worker_id))
                .key(core_pool(capability))
                .key(&tkey)
                .key(core_running(worker_id))
                .key(core_meta(worker_id))
                .key(core_affinity(worker_id))
                .key(core_inbox(worker_id))
                .arg(worker_id.to_string())
                .arg(&member)
                .arg(job_id.to_string())
                .arg(attempt.to_string())
                .arg(started_at_ms.to_string())
                .arg(&task_span_id)
                .arg(&read_versions_json)
                .arg(&expected_write_versions_json)
                .arg(&frame_json)
                .invoke_async(&mut redis)
                .await
                .map_err(|e| e.to_string())?;
            if committed == 0 {
                // Selected core's lease expired or it was evicted during L1 assembly: re-enqueue.
                let _: () = redis
                    .zadd(&runq_key, &member, runq_score(task_node.priority, now_ms()))
                    .await
                    .map_err(|e| e.to_string())?;
                debug!(
                    %job_id,
                    %task_id,
                    %worker_id,
                    %capability,
                    "selected core lease expired before dispatch commit; re-enqueued task"
                );
                continue;
            }

            let dispatch_only = dispatch_start.elapsed().saturating_sub(l1_elapsed);
            state.metrics.record_dispatch_overhead(dispatch_only);
            for paged in &report.paged_in_keys {
                state.telemetry.emit(TelemetryDraft::new(
                    trace_id.clone(),
                    new_span_id(),
                    Some(task_span_id.clone()),
                    Some(job_id),
                    Some(task_id.clone()),
                    Some(worker_id),
                    EventCategory::Memory,
                    EventType::RamPagedIn,
                    Severity::Info,
                    serde_json::json!({
                        "key": sanitize_key(&paged.key),
                        "actual_version": paged.version,
                        "token_count": paged.token_count,
                        "byte_size": paged.byte_size,
                        "tier": "RAM",
                    }),
                ));
            }
            state.telemetry.emit(TelemetryDraft::new(
                trace_id.clone(),
                new_span_id(),
                Some(task_span_id.clone()),
                Some(job_id),
                Some(task_id.clone()),
                Some(worker_id),
                EventCategory::Memory,
                EventType::L1Assembled,
                Severity::Info,
                serde_json::json!({
                    "token_count": report.total_tokens,
                    "truncated_tokens": report.truncated_tokens,
                    "tier": "L1",
                }),
            ));
            let ready_at_ms: u64 = tmeta
                .get("ready_at_ms")
                .and_then(|v| v.parse().ok())
                .unwrap_or(started_at_ms);
            let queue_wait_ms = started_at_ms.saturating_sub(ready_at_ms);
            let affinity_hit = chosen.affinity_jobs.contains(&job_id);
            state.telemetry.emit(TelemetryDraft::new(
                trace_id,
                task_span_id,
                Some(root_span_id),
                Some(job_id),
                Some(task_id.clone()),
                Some(worker_id),
                EventCategory::Scheduler,
                EventType::TaskDispatched,
                Severity::Info,
                serde_json::json!({
                    "from_state": "READY",
                    "to_state": "RUNNING",
                    "capability": capability.as_str(),
                    "attempt": attempt.max(1),
                    "queue_wait_ms": queue_wait_ms,
                    "affinity_hit": affinity_hit,
                }),
            ));

            state.inbox_notify.notify_waiters();
            debug!(%job_id, %task_id, %worker_id, %attempt, %capability, "dispatched task");
        }
    }

    Ok(())
}

/// Scans capability pools and reclaims tasks owned by cores whose lease expired (`RFC-002 §3.3`).
pub async fn reap_dead_cores_once(state: &AppState) -> Result<usize, String> {
    let mut redis = state.redis.clone();
    let mut reaped = 0usize;

    for capability in CapabilityClass::ALL {
        let pool_key = core_pool(capability);
        let members: Vec<String> = redis.smembers(&pool_key).await.map_err(|e| e.to_string())?;

        for member in members {
            let Ok(worker_id) = Uuid::parse_str(&member) else {
                continue;
            };
            let cmeta: BTreeMap<String, String> = redis
                .hgetall(core_meta(worker_id))
                .await
                .unwrap_or_default();

            let reap_result: Vec<String> = redis::Script::new(REAP_CORE_LUA)
                .key(core_lease(worker_id))
                .key(&pool_key)
                .key(core_meta(worker_id))
                .key(core_affinity(worker_id))
                .key(core_inbox(worker_id))
                .key(core_running(worker_id))
                .arg(&member)
                .invoke_async(&mut redis)
                .await
                .map_err(|e| e.to_string())?;
            if reap_result.first().map(String::as_str) != Some("1") {
                continue;
            }
            let running_members = &reap_result[1..];

            info!(%worker_id, %capability, "reaping expired worker core");
            reaped += 1;

            let provider = cmeta
                .get("provider")
                .filter(|s| !s.is_empty())
                .cloned()
                .unwrap_or_else(|| "unknown".to_owned());
            let model_id = cmeta
                .get("model_id")
                .filter(|s| !s.is_empty())
                .cloned()
                .unwrap_or_else(|| "unknown".to_owned());
            let max_threads: u16 = cmeta
                .get("max_concurrent_threads")
                .and_then(|v| v.parse().ok())
                .unwrap_or(1)
                .max(1);

            state.telemetry.emit(TelemetryDraft::new(
                new_trace_id(),
                new_span_id(),
                None,
                None,
                None,
                Some(worker_id),
                EventCategory::Core,
                EventType::CoreEvicted,
                Severity::Error,
                serde_json::json!({
                    "capability": capability.as_str(),
                    "provider": provider,
                    "model_id": model_id,
                    "active_threads": running_members.len(),
                    "max_threads": max_threads,
                    "orphaned_tasks": running_members.len(),
                }),
            ));

            for task_mem in running_members {
                let Some((job_id, task_id)) = parse_task_member(task_mem) else {
                    continue;
                };
                let tkey = task_state(job_id, &task_id);
                let tmeta: BTreeMap<String, String> =
                    redis.hgetall(&tkey).await.map_err(|e| e.to_string())?;
                if tmeta.get("state").map(String::as_str) != Some(TaskState::Running.as_str()) {
                    continue;
                }
                if tmeta.get("worker_id").map(String::as_str) != Some(member.as_str()) {
                    continue;
                }

                let attempt: u32 = tmeta
                    .get("attempt")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(1);

                let _: () = redis
                    .hdel(&tkey, "worker_id")
                    .await
                    .map_err(|e| e.to_string())?;

                handle_task_failure(
                    state,
                    job_id,
                    &task_id,
                    attempt,
                    true,
                    None,
                    "dead core lease expired",
                )
                .await?;
            }
        }
    }

    Ok(reaped)
}

/// Promotes due `RETRY_WAIT` tasks back to `READY` and enforces task timeouts / job deadlines.
pub async fn sweep_retries_and_timeouts_once(state: &AppState) -> Result<(), String> {
    let mut redis = state.redis.clone();
    let now = now_ms();

    // 1. Promote due retries from silicore:retryq.
    let due: Vec<String> = redis
        .zrangebyscore(RETRY_QUEUE_KEY, "-inf", now as f64)
        .await
        .map_err(|e| e.to_string())?;

    let mut promoted_any = false;
    for member in due {
        let removed: i64 = redis
            .zrem(RETRY_QUEUE_KEY, &member)
            .await
            .map_err(|e| e.to_string())?;
        if removed == 0 {
            continue;
        }
        let Some((job_id, task_id)) = parse_task_member(&member) else {
            continue;
        };
        let tkey = task_state(job_id, &task_id);
        let tmeta: BTreeMap<String, String> =
            redis.hgetall(&tkey).await.map_err(|e| e.to_string())?;
        if tmeta.get("state").map(String::as_str) != Some(TaskState::RetryWait.as_str()) {
            continue;
        }
        let Some(node) = load_task_node(&mut redis, job_id, &task_id).await? else {
            continue;
        };
        let capability = tmeta
            .get("capability")
            .and_then(|s| CapabilityClass::from_str(s).ok())
            .unwrap_or(node.capability);

        let score = runq_score(node.priority, now);
        let _: () = redis::pipe()
            .atomic()
            .hset_multiple(
                &tkey,
                &[
                    ("state", TaskState::Ready.as_str().to_owned()),
                    ("ready_at_ms", now.to_string()),
                ],
            )
            .zadd(run_queue(capability), &member, score)
            .query_async(&mut redis)
            .await
            .map_err(|e| e.to_string())?;
        let attempt: u32 = tmeta
            .get("attempt")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(job_id);
        let mut payload = serde_json::json!({
            "from_state": "RETRY_WAIT",
            "to_state": "READY",
            "capability": capability.as_str(),
            "reason": "retry_backoff_elapsed",
        });
        if attempt >= 1 {
            payload["attempt"] = serde_json::json!(attempt);
        }
        state.telemetry.emit(TelemetryDraft::new(
            trace_id,
            new_span_id(),
            Some(root_span_id),
            Some(job_id),
            Some(task_id),
            None,
            EventCategory::Scheduler,
            EventType::TaskStateChanged,
            Severity::Info,
            payload,
        ));
        promoted_any = true;
    }

    if promoted_any {
        state.dispatch_notify.notify_waiters();
    }

    // 2. Enforce job deadlines and per-task execution timeouts.
    let active_jobs: Vec<String> = redis
        .smembers(ACTIVE_JOBS_KEY)
        .await
        .map_err(|e| e.to_string())?;

    for job_str in active_jobs {
        let Ok(job_id) = Uuid::parse_str(&job_str) else {
            continue;
        };
        let jmeta: BTreeMap<String, String> = redis
            .hgetall(job_meta(job_id))
            .await
            .map_err(|e| e.to_string())?;
        if jmeta.get("status").map(String::as_str) != Some("RUNNING") {
            let _: i64 = redis.srem(ACTIVE_JOBS_KEY, &job_str).await.unwrap_or(0);
            continue;
        }

        let deadline_ms: u64 = jmeta
            .get("deadline_ms")
            .and_then(|v| v.parse().ok())
            .unwrap_or(u64::MAX);
        if now > deadline_ms {
            warn!(%job_id, "job deadline exceeded; aborting job");
            abort_job(state, job_id, "DEADLINE_EXCEEDED").await?;
            continue;
        }

        let node_ids: Vec<String> = redis
            .hkeys(job_nodes(job_id))
            .await
            .map_err(|e| e.to_string())?;
        for task_id in node_ids {
            let tkey = task_state(job_id, &task_id);
            let tmeta: BTreeMap<String, String> =
                redis.hgetall(&tkey).await.map_err(|e| e.to_string())?;
            if tmeta.get("state").map(String::as_str) != Some(TaskState::Running.as_str()) {
                continue;
            }
            let started_at_ms: u64 = tmeta
                .get("started_at_ms")
                .and_then(|v| v.parse().ok())
                .unwrap_or(now);
            let Some(node) = load_task_node(&mut redis, job_id, &task_id).await? else {
                continue;
            };
            if now > started_at_ms.saturating_add(node.timeout_ms) {
                warn!(%job_id, %task_id, "task execution timeout exceeded");
                if let Some(wid) = tmeta.get("worker_id").and_then(|s| Uuid::parse_str(s).ok()) {
                    let _ = release_core_slot(&mut redis, wid, job_id, &task_id).await;
                }
                let attempt: u32 = tmeta
                    .get("attempt")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(1);
                let _: () = redis.hdel(&tkey, "worker_id").await.unwrap_or(());
                handle_task_failure(
                    state,
                    job_id,
                    &task_id,
                    attempt,
                    true,
                    Some(ExecutionErrorCode::UpstreamTimeout),
                    "task execution timeout exceeded",
                )
                .await?;
            }
        }
    }

    Ok(())
}

/// Sweeps `silicore:io_deadlines` for expired `SUSPENDED_IO` tasks (`RFC-003 §5.4`).
pub async fn sweep_suspended_io_timeouts_once(state: &AppState) -> Result<usize, String> {
    let mut redis = state.redis.clone();
    let now = now_ms();
    let expired: Vec<String> = redis
        .zrangebyscore(IO_DEADLINES_KEY, "-inf", now as f64)
        .await
        .map_err(|e| e.to_string())?;

    let mut reclaimed = 0usize;
    for member in expired {
        let removed: i64 = redis
            .zrem(IO_DEADLINES_KEY, &member)
            .await
            .map_err(|e| e.to_string())?;
        if removed == 0 {
            continue;
        }
        let Some((job_id, task_id)) = parse_task_member(&member) else {
            continue;
        };

        state.io_barrier.cancel_and_remove(job_id, &task_id);
        let claimed = claim_suspended_io(
            &mut redis,
            job_id,
            &task_id,
            None,
            None,
            TaskState::RetryWait,
            false,
            false,
        )
        .await?;
        if !claimed {
            continue;
        }

        let suspended_at_ms: u64 = redis
            .hget::<_, _, Option<String>>(
                silicore_mem::continuation_frame(job_id, &task_id),
                "suspended_at_ms",
            )
            .await
            .ok()
            .flatten()
            .and_then(|s| s.parse().ok())
            .unwrap_or(now);
        state.metrics.dec_suspended_io_active();
        state
            .metrics
            .record_suspended_io_duration_ms(now.saturating_sub(suspended_at_ms));

        let attempt: u32 = redis
            .hget::<_, _, Option<String>>(task_state(job_id, &task_id), "attempt")
            .await
            .ok()
            .flatten()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1);

        cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task_id).await;
        warn!(%job_id, %task_id, %attempt, "SUSPENDED_IO deadline exceeded; reclaiming task");
        handle_task_failure(
            state,
            job_id,
            &task_id,
            attempt,
            true,
            Some(ExecutionErrorCode::UpstreamTimeout),
            "ERR_MCP_IO_TIMEOUT",
        )
        .await?;
        reclaimed += 1;
    }

    Ok(reclaimed)
}

/// Handles a failed, timed-out, orphaned, or CAS-conflicted task attempt.
pub async fn handle_task_failure(
    state: &AppState,
    job_id: Uuid,
    task_id: &str,
    attempt: u32,
    retryable: bool,
    error_code: Option<ExecutionErrorCode>,
    reason: &str,
) -> Result<TaskState, String> {
    let mut redis = state.redis.clone();
    let Some(node) = load_task_node(&mut redis, job_id, task_id).await? else {
        return Err(format!("missing task node {task_id} for job {job_id}"));
    };
    let tkey = task_state(job_id, task_id);
    let prev_meta: BTreeMap<String, String> = redis.hgetall(&tkey).await.unwrap_or_default();
    let from_state = prev_meta
        .get("state")
        .and_then(|s| TaskState::from_str(s).ok())
        .unwrap_or(TaskState::Running);
    let safe_reason = if reason.is_empty() {
        "task_failure"
    } else {
        reason
    };

    if retryable && attempt < u32::from(node.retry_policy.max_attempts) {
        let current_cap: CapabilityClass = prev_meta
            .get("capability")
            .and_then(|s| CapabilityClass::from_str(s).ok())
            .unwrap_or(node.capability);

        let escalate =
            should_escalate_capability(attempt, error_code, node.retry_policy.escalate_capability)
                .or_else(|| {
                    if attempt >= 2 && reason.contains("ERR_MAX_IO_ROUNDS_EXCEEDED") {
                        node.retry_policy.escalate_capability
                    } else {
                        None
                    }
                });
        let next_cap = escalate.unwrap_or(current_cap);

        let ready_at_ms =
            now_ms().saturating_add(compute_backoff_ms(node.retry_policy.backoff_ms, attempt));
        let member = task_member(job_id, task_id);

        let mut pipe = redis::pipe();
        pipe.atomic()
            .hset_multiple(
                &tkey,
                &[
                    ("state", TaskState::RetryWait.as_str().to_owned()),
                    ("capability", next_cap.as_str().to_owned()),
                    ("last_error", reason.to_owned()),
                    ("resuming", "0".to_owned()),
                ],
            )
            .hdel(&tkey, "worker_id")
            .zadd(RETRY_QUEUE_KEY, &member, ready_at_ms as f64);
        let _: () = pipe
            .query_async(&mut redis)
            .await
            .map_err(|e| e.to_string())?;

        let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(job_id);
        state.telemetry.emit(TelemetryDraft::new(
            trace_id.clone(),
            new_span_id(),
            Some(root_span_id.clone()),
            Some(job_id),
            Some(task_id.to_owned()),
            None,
            EventCategory::Scheduler,
            EventType::TaskStateChanged,
            Severity::Warn,
            serde_json::json!({
                "from_state": from_state.as_str(),
                "to_state": "RETRY_WAIT",
                "capability": next_cap.as_str(),
                "attempt": attempt.max(1),
                "reason": safe_reason,
            }),
        ));
        if escalate.is_some() && next_cap != current_cap {
            state.telemetry.emit(TelemetryDraft::new(
                trace_id,
                new_span_id(),
                Some(root_span_id),
                Some(job_id),
                Some(task_id.to_owned()),
                None,
                EventCategory::Scheduler,
                EventType::TaskEscalated,
                Severity::Warn,
                serde_json::json!({
                    "from_state": from_state.as_str(),
                    "to_state": "RETRY_WAIT",
                    "capability": current_cap.as_str(),
                    "escalated_to": next_cap.as_str(),
                    "attempt": attempt.max(1),
                    "reason": safe_reason,
                }),
            ));
        }

        debug!(%job_id, %task_id, %attempt, %next_cap, %ready_at_ms, "scheduled task retry");
        return Ok(TaskState::RetryWait);
    }

    // Terminal failure: clean up any IO state, mark FAILED, and cascade CANCELLED downstream.
    cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, task_id).await;
    let _: () = redis::pipe()
        .atomic()
        .hset_multiple(
            &tkey,
            &[
                ("state", TaskState::Failed.as_str().to_owned()),
                ("last_error", reason.to_owned()),
                ("resuming", "0".to_owned()),
            ],
        )
        .hdel(&tkey, "worker_id")
        .query_async(&mut redis)
        .await
        .map_err(|e| e.to_string())?;

    let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(job_id);
    let cap_str = prev_meta
        .get("capability")
        .cloned()
        .unwrap_or_else(|| node.capability.as_str().to_owned());
    state.telemetry.emit(TelemetryDraft::new(
        trace_id,
        new_span_id(),
        Some(root_span_id),
        Some(job_id),
        Some(task_id.to_owned()),
        None,
        EventCategory::Scheduler,
        EventType::TaskStateChanged,
        Severity::Error,
        serde_json::json!({
            "from_state": from_state.as_str(),
            "to_state": "FAILED",
            "capability": cap_str,
            "attempt": attempt.max(1),
            "reason": safe_reason,
        }),
    ));
    state.telemetry.clear_task_span(job_id, task_id);

    cascade_cancel_downstream(state, &mut redis, job_id, task_id).await?;
    reconcile_job_status(state, job_id).await?;

    Ok(TaskState::Failed)
}

async fn cascade_cancel_downstream(
    state: &AppState,
    redis: &mut ConnectionManager,
    job_id: Uuid,
    failed_task_id: &str,
) -> Result<(), String> {
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    queue.push_back(failed_task_id.to_owned());

    while let Some(curr) = queue.pop_front() {
        let children: Vec<String> = redis
            .smembers(job_children(job_id, &curr))
            .await
            .map_err(|e| e.to_string())?;
        for child in children {
            if !visited.insert(child.clone()) {
                continue;
            }
            let ckey = task_state(job_id, &child);
            let cmeta: BTreeMap<String, String> =
                redis.hgetall(&ckey).await.map_err(|e| e.to_string())?;
            let cstate = cmeta.get("state").and_then(|s| TaskState::from_str(s).ok());
            if matches!(
                cstate,
                Some(TaskState::Completed | TaskState::Failed | TaskState::Cancelled)
            ) {
                continue;
            }
            cleanup_task_io_state(redis, &state.io_barrier, job_id, &child).await;
            let member = task_member(job_id, &child);
            let cap = cmeta
                .get("capability")
                .and_then(|s| CapabilityClass::from_str(s).ok());

            let mut pipe = redis::pipe();
            pipe.atomic()
                .hset_multiple(
                    &ckey,
                    &[
                        ("state", TaskState::Cancelled.as_str().to_owned()),
                        ("last_error", "upstream task failed".to_owned()),
                        ("resuming", "0".to_owned()),
                    ],
                )
                .hdel(&ckey, "worker_id")
                .zrem(RETRY_QUEUE_KEY, &member);
            if let Some(c) = cap {
                pipe.zrem(run_queue(c), &member);
            }
            let _: () = pipe.query_async(redis).await.map_err(|e| e.to_string())?;

            if let Some(wid) = cmeta.get("worker_id").and_then(|s| Uuid::parse_str(s).ok()) {
                let _ = release_core_slot(redis, wid, job_id, &child).await;
            }

            let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(job_id);
            let mut payload = serde_json::json!({
                "from_state": cstate.unwrap_or(TaskState::Pending).as_str(),
                "to_state": "CANCELLED",
                "capability": cap.unwrap_or(CapabilityClass::FastExtract).as_str(),
                "reason": "upstream_task_failed",
            });
            let c_attempt: u32 = cmeta
                .get("attempt")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            if c_attempt >= 1 {
                payload["attempt"] = serde_json::json!(c_attempt);
            }
            state.telemetry.emit(TelemetryDraft::new(
                trace_id,
                new_span_id(),
                Some(root_span_id),
                Some(job_id),
                Some(child.clone()),
                None,
                EventCategory::Scheduler,
                EventType::TaskStateChanged,
                Severity::Warn,
                payload,
            ));
            state.telemetry.clear_task_span(job_id, &child);

            queue.push_back(child);
        }
    }

    Ok(())
}

/// Aborts an entire job (budget exceeded or wall-time deadline exceeded), cancelling all
/// non-terminal tasks and persisting `FAILED` status to PostgreSQL.
pub async fn abort_job(state: &AppState, job_id: Uuid, reason: &str) -> Result<(), String> {
    let mut redis = state.redis.clone();

    let node_ids: Vec<String> = redis
        .hkeys(job_nodes(job_id))
        .await
        .map_err(|e| e.to_string())?;

    for task_id in node_ids {
        let tkey = task_state(job_id, &task_id);
        let tmeta: BTreeMap<String, String> =
            redis.hgetall(&tkey).await.map_err(|e| e.to_string())?;
        let tstate = tmeta.get("state").and_then(|s| TaskState::from_str(s).ok());
        if matches!(
            tstate,
            Some(TaskState::Completed | TaskState::Failed | TaskState::Cancelled)
        ) {
            continue;
        }
        cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task_id).await;
        let member = task_member(job_id, &task_id);
        let cap = tmeta
            .get("capability")
            .and_then(|s| CapabilityClass::from_str(s).ok());

        let mut pipe = redis::pipe();
        pipe.atomic()
            .hset_multiple(
                &tkey,
                &[
                    ("state", TaskState::Cancelled.as_str().to_owned()),
                    ("last_error", reason.to_owned()),
                    ("resuming", "0".to_owned()),
                ],
            )
            .hdel(&tkey, "worker_id")
            .zrem(RETRY_QUEUE_KEY, &member);
        if let Some(c) = cap {
            pipe.zrem(run_queue(c), &member);
        }
        let _: () = pipe
            .query_async(&mut redis)
            .await
            .map_err(|e| e.to_string())?;

        if let Some(wid) = tmeta.get("worker_id").and_then(|s| Uuid::parse_str(s).ok()) {
            let _ = release_core_slot(&mut redis, wid, job_id, &task_id).await;
        }

        let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(job_id);
        let safe_reason = if reason.is_empty() {
            "job_aborted"
        } else {
            reason
        };
        let mut payload = serde_json::json!({
            "from_state": tstate.unwrap_or(TaskState::Pending).as_str(),
            "to_state": "CANCELLED",
            "capability": cap.unwrap_or(CapabilityClass::FastExtract).as_str(),
            "reason": safe_reason,
        });
        let t_attempt: u32 = tmeta
            .get("attempt")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        if t_attempt >= 1 {
            payload["attempt"] = serde_json::json!(t_attempt);
        }
        state.telemetry.emit(TelemetryDraft::new(
            trace_id,
            new_span_id(),
            Some(root_span_id),
            Some(job_id),
            Some(task_id.clone()),
            None,
            EventCategory::Scheduler,
            EventType::TaskStateChanged,
            Severity::Warn,
            payload,
        ));
    }

    let jmeta: BTreeMap<String, String> = redis.hgetall(job_meta(job_id)).await.unwrap_or_default();
    sync_job_to_postgres(&mut redis, &state.pg, job_id, "FAILED").await?;

    let _: () = redis::pipe()
        .atomic()
        .hset_multiple(
            job_meta(job_id),
            &[("status", "FAILED"), ("abort_reason", reason)],
        )
        .srem(ACTIVE_JOBS_KEY, job_id.to_string())
        .query_async(&mut redis)
        .await
        .map_err(|e| e.to_string())?;

    let (trace_id, root_span_id, cached_started, cached_nodes) = state.telemetry.job_trace(job_id);
    let created_at_ms: u64 = jmeta
        .get("created_at_ms")
        .and_then(|v| v.parse().ok())
        .unwrap_or(cached_started);
    let node_count: usize = jmeta
        .get("node_count")
        .and_then(|v| v.parse().ok())
        .unwrap_or(cached_nodes)
        .max(1);
    let tokens_used: u64 = jmeta
        .get("tokens_used")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let cost_usd: f64 = jmeta
        .get("cost_usd")
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0)
        .max(0.0);
    let wall_time_ms = now_ms().saturating_sub(created_at_ms);
    state.metrics.record_job_wall_time_ms(wall_time_ms);
    state.telemetry.emit(TelemetryDraft::new(
        trace_id,
        root_span_id,
        None,
        Some(job_id),
        None,
        None,
        EventCategory::Job,
        EventType::JobBudgetAborted,
        Severity::Error,
        serde_json::json!({
            "node_count": node_count,
            "tokens_used": tokens_used,
            "cost_usd": cost_usd,
            "wall_time_ms": wall_time_ms,
            "abort_reason": reason,
        }),
    ));
    state.telemetry.clear_job_trace(job_id);
    state.dispatch_notify.notify_waiters();
    Ok(())
}

/// Checks whether all tasks in a job are terminal and updates job status accordingly.
pub async fn reconcile_job_status(state: &AppState, job_id: Uuid) -> Result<(), String> {
    let mut redis = state.redis.clone();
    let jstatus: Option<String> = redis
        .hget(job_meta(job_id), "status")
        .await
        .map_err(|e| e.to_string())?;
    if jstatus.as_deref() != Some("RUNNING") {
        return Ok(());
    }

    let node_ids: Vec<String> = redis
        .hkeys(job_nodes(job_id))
        .await
        .map_err(|e| e.to_string())?;
    if node_ids.is_empty() {
        return Ok(());
    }

    let mut any_non_terminal = false;
    let mut any_failed = false;
    for task_id in node_ids {
        let st: Option<String> = redis
            .hget(task_state(job_id, &task_id), "state")
            .await
            .map_err(|e| e.to_string())?;
        match st.and_then(|s| TaskState::from_str(&s).ok()) {
            Some(TaskState::Completed) => {}
            Some(TaskState::Failed | TaskState::Cancelled) => any_failed = true,
            _ => {
                any_non_terminal = true;
                break;
            }
        }
    }

    if any_non_terminal {
        return Ok(());
    }

    let final_status = if any_failed { "FAILED" } else { "COMPLETED" };
    let jmeta: BTreeMap<String, String> = redis.hgetall(job_meta(job_id)).await.unwrap_or_default();
    sync_job_to_postgres(&mut redis, &state.pg, job_id, final_status).await?;

    let _: () = redis::pipe()
        .atomic()
        .hset(job_meta(job_id), "status", final_status)
        .srem(ACTIVE_JOBS_KEY, job_id.to_string())
        .query_async(&mut redis)
        .await
        .map_err(|e| e.to_string())?;

    let (trace_id, root_span_id, cached_started, cached_nodes) = state.telemetry.job_trace(job_id);
    let created_at_ms: u64 = jmeta
        .get("created_at_ms")
        .and_then(|v| v.parse().ok())
        .unwrap_or(cached_started);
    let node_count: usize = jmeta
        .get("node_count")
        .and_then(|v| v.parse().ok())
        .unwrap_or(cached_nodes)
        .max(1);
    let tokens_used: u64 = jmeta
        .get("tokens_used")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let cost_usd: f64 = jmeta
        .get("cost_usd")
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0)
        .max(0.0);
    let (event_type, severity) = if any_failed {
        (EventType::JobFailed, Severity::Error)
    } else {
        (EventType::JobCompleted, Severity::Info)
    };
    let wall_time_ms = now_ms().saturating_sub(created_at_ms);
    state.metrics.record_job_wall_time_ms(wall_time_ms);
    state.telemetry.emit(TelemetryDraft::new(
        trace_id,
        root_span_id,
        None,
        Some(job_id),
        None,
        None,
        EventCategory::Job,
        event_type,
        severity,
        serde_json::json!({
            "node_count": node_count,
            "tokens_used": tokens_used,
            "cost_usd": cost_usd,
            "wall_time_ms": wall_time_ms,
            "abort_reason": null,
        }),
    ));
    state.telemetry.clear_job_trace(job_id);
    info!(%job_id, status = final_status, "job reached terminal state");
    Ok(())
}

/// Syncs `status`, `tokens_used`, and `cost_usd` from Redis job metadata to PostgreSQL.
pub async fn sync_job_to_postgres(
    redis: &mut ConnectionManager,
    pg: &sqlx::PgPool,
    job_id: Uuid,
    status: &str,
) -> Result<(), String> {
    let jmeta: BTreeMap<String, String> = redis
        .hgetall(job_meta(job_id))
        .await
        .map_err(|e| e.to_string())?;
    let tokens_used: i64 = jmeta
        .get("tokens_used")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let cost_usd: f64 = jmeta
        .get("cost_usd")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);

    sqlx::query(
        r#"
        UPDATE silicore_jobs
        SET status = $2, tokens_used = $3, cost_usd = $4, updated_at = NOW()
        WHERE job_id = $1
        "#,
    )
    .bind(job_id)
    .bind(status)
    .bind(tokens_used)
    .bind(cost_usd)
    .execute(pg)
    .await
    .map_err(|e| e.to_string())?;

    Ok(())
}
