use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde_json::Value;
use silicore_dag::{CapabilityClass, TaskNode, TaskState};
use silicore_mcp::{BusCallOutcome, ToolCallRequest};
use silicore_mem::{
    ContinuationTurn, IO_BARRIER_RECORD_LUA, IO_DEADLINES_KEY, ToolResultEnvelope,
    ToolResultStatus, cas_commit_artifact, continuation_frame, io_pending, io_results, job_meta,
    l3_artifact, load_continuation_state, normalize_spill_key, run_queue, save_continuation_state,
    task_state, utf8_safe_prefix,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::scheduler::{handle_task_failure, runq_score, task_member};
use crate::state::{AppState, now_ms};
use crate::worker::{ExecutionErrorCode, McpToolCall};

/// Atomic state guard for transitioning a task out of `SUSPENDED_IO` exactly once.
///
/// KEYS[1]: task state hash
/// KEYS[2]: job meta hash
/// ARGV[1]: expected attempt ("" to ignore)
/// ARGV[2]: expected io_round ("" to ignore)
/// ARGV[3]: next state ("READY" | "RETRY_WAIT" | "FAILED" | "CANCELLED")
/// ARGV[4]: resuming flag ("1" or "0")
/// ARGV[5]: require job status == "RUNNING" ("1" or "0")
const CLAIM_SUSPENDED_IO_LUA: &str = r#"
local state = redis.call("HGET", KEYS[1], "state")
if state ~= "SUSPENDED_IO" then
    return 0
end
if ARGV[1] ~= "" then
    local attempt = redis.call("HGET", KEYS[1], "attempt") or ""
    if attempt ~= ARGV[1] then
        return 0
    end
end
if ARGV[2] ~= "" then
    local round = redis.call("HGET", KEYS[1], "io_round") or ""
    if round ~= ARGV[2] then
        return 0
    end
end
if ARGV[5] == "1" then
    local jstatus = redis.call("HGET", KEYS[2], "status") or ""
    if jstatus ~= "RUNNING" then
        return 0
    end
end
redis.call("HSET", KEYS[1], "state", ARGV[3], "resuming", ARGV[4])
redis.call("HDEL", KEYS[1], "worker_id")
return 1
"#;

/// Tracks active `SUSPENDED_IO` fan-out cancellation tokens per `(job_id, task_id)`.
#[derive(Clone, Default)]
pub struct IoBarrierManager {
    active_barriers: Arc<DashMap<(Uuid, String), CancellationToken>>,
}

impl IoBarrierManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, job_id: Uuid, task_id: &str) -> CancellationToken {
        let key = (job_id, task_id.to_owned());
        let token = CancellationToken::new();
        if let Some(prev) = self.active_barriers.insert(key, token.clone()) {
            prev.cancel();
        }
        token
    }

    pub fn cancel_and_remove(&self, job_id: Uuid, task_id: &str) {
        if let Some((_, token)) = self.active_barriers.remove(&(job_id, task_id.to_owned())) {
            token.cancel();
        }
    }

    pub fn remove(&self, job_id: Uuid, task_id: &str) {
        self.active_barriers.remove(&(job_id, task_id.to_owned()));
    }

    pub fn cancel_all(&self) {
        let keys: Vec<(Uuid, String)> = self
            .active_barriers
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        for key in keys {
            if let Some((_, token)) = self.active_barriers.remove(&key) {
                token.cancel();
            }
        }
    }
}

/// Atomically claims a task out of `SUSPENDED_IO`. Returns `true` only to the single winning caller.
#[allow(clippy::too_many_arguments)]
pub async fn claim_suspended_io(
    redis: &mut ConnectionManager,
    job_id: Uuid,
    task_id: &str,
    expected_attempt: Option<u32>,
    expected_round: Option<u8>,
    next_state: TaskState,
    resuming: bool,
    require_job_running: bool,
) -> Result<bool, String> {
    let script = redis::Script::new(CLAIM_SUSPENDED_IO_LUA);
    let claimed: i64 = script
        .key(task_state(job_id, task_id))
        .key(job_meta(job_id))
        .arg(expected_attempt.map(|v| v.to_string()).unwrap_or_default())
        .arg(expected_round.map(|v| v.to_string()).unwrap_or_default())
        .arg(next_state.as_str())
        .arg(if resuming { "1" } else { "0" })
        .arg(if require_job_running { "1" } else { "0" })
        .invoke_async(redis)
        .await
        .map_err(|e| e.to_string())?;
    Ok(claimed == 1)
}

/// Cancels any active fan-out barrier token and deletes all continuation/IO keys for `(job_id, task_id)`.
pub async fn cleanup_task_io_state(
    redis: &mut ConnectionManager,
    io_barrier: &IoBarrierManager,
    job_id: Uuid,
    task_id: &str,
) {
    io_barrier.cancel_and_remove(job_id, task_id);
    let member = task_member(job_id, task_id);
    let res: Result<(), redis::RedisError> = redis::pipe()
        .atomic()
        .zrem(IO_DEADLINES_KEY, member)
        .del(continuation_frame(job_id, task_id))
        .del(io_pending(job_id, task_id))
        .del(io_results(job_id, task_id))
        .query_async(redis)
        .await;
    if let Err(err) = res {
        warn!(%job_id, %task_id, error = %err, "failed to clean up task IO state");
    }
}

/// Spawns parallel async MCP tool invocations for a `SUSPENDED_IO` batch.
///
/// Never blocks the HTTP handler or holds any worker core slot.
pub fn spawn_fanout(
    state: AppState,
    job_id: Uuid,
    task: TaskNode,
    attempt: u32,
    round: u8,
    deadline_ms: u64,
    tool_calls: Vec<McpToolCall>,
) {
    let cancel = state.io_barrier.register(job_id, &task.id);
    let spill_preview_bytes = usize::try_from(state.mcp_bus.bus_defaults().spill_preview_bytes)
        .unwrap_or(4096)
        .max(1);

    for tc in tool_calls {
        let state = state.clone();
        let task = task.clone();
        let cancel = cancel.clone();

        tokio::spawn(async move {
            let remaining_ms = deadline_ms.saturating_sub(now_ms());
            let outcome = if remaining_ms == 0 {
                BusCallOutcome::InfrastructureFault {
                    error_code: "ERR_MCP_TIMEOUT",
                    message: "SUSPENDED_IO deadline elapsed before call dispatch".to_owned(),
                }
            } else {
                let req = ToolCallRequest {
                    server: tc.server.clone(),
                    tool: tc.tool.clone(),
                    arguments: Value::Object(tc.arguments.clone()),
                    mcp_permissions: task.mcp_permissions.clone(),
                    remaining_task_timeout: Some(Duration::from_millis(remaining_ms)),
                };
                tokio::select! {
                    () = cancel.cancelled() => {
                        debug!(%job_id, task_id = %task.id, call_id = %tc.call_id, "cancelled sibling MCP call");
                        return;
                    }
                    out = state.mcp_bus.execute_tool_call(req) => out,
                }
            };

            if cancel.is_cancelled() {
                return;
            }

            match outcome {
                BusCallOutcome::Ok {
                    content,
                    latency_ms,
                    ..
                } => {
                    let envelope = build_ok_envelope(
                        &state,
                        job_id,
                        &task.id,
                        &tc.server,
                        &tc.call_id,
                        content,
                        latency_ms,
                        spill_preview_bytes,
                    )
                    .await;
                    record_and_maybe_resume(
                        &state, job_id, &task, attempt, round, &cancel, envelope,
                    )
                    .await;
                }
                BusCallOutcome::ToolApplicationError {
                    error_code,
                    message,
                    latency_ms,
                } => {
                    let envelope = ToolResultEnvelope {
                        call_id: tc.call_id.clone(),
                        status: ToolResultStatus::Error,
                        error_code: Some(error_code),
                        latency_ms,
                        truncated: false,
                        spill_key: None,
                        content: Value::String(message),
                    };
                    record_and_maybe_resume(
                        &state, job_id, &task, attempt, round, &cancel, envelope,
                    )
                    .await;
                }
                BusCallOutcome::PermissionDenied { error_code, .. } => {
                    cancel.cancel();
                    let mut redis = state.redis.clone();
                    match claim_suspended_io(
                        &mut redis,
                        job_id,
                        &task.id,
                        Some(attempt),
                        Some(round),
                        TaskState::Failed,
                        false,
                        false,
                    )
                    .await
                    {
                        Ok(true) => {
                            cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task.id)
                                .await;
                            let _ = handle_task_failure(
                                &state, job_id, &task.id, attempt, false, None, error_code,
                            )
                            .await;
                        }
                        Ok(false) => {}
                        Err(err) => {
                            warn!(%job_id, task_id = %task.id, error = %err, "claim_suspended_io failed")
                        }
                    }
                }
                BusCallOutcome::InfrastructureFault {
                    error_code,
                    message,
                } => {
                    cancel.cancel();
                    let mut redis = state.redis.clone();
                    match claim_suspended_io(
                        &mut redis,
                        job_id,
                        &task.id,
                        Some(attempt),
                        Some(round),
                        TaskState::RetryWait,
                        false,
                        true,
                    )
                    .await
                    {
                        Ok(true) => {
                            cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task.id)
                                .await;
                            let reason =
                                if error_code == "ERR_MCP_TIMEOUT" && now_ms() >= deadline_ms {
                                    "ERR_MCP_IO_TIMEOUT".to_owned()
                                } else {
                                    format!("{error_code}: {message}")
                                };
                            let _ = handle_task_failure(
                                &state,
                                job_id,
                                &task.id,
                                attempt,
                                true,
                                Some(ExecutionErrorCode::UpstreamTimeout),
                                &reason,
                            )
                            .await;
                        }
                        Ok(false) => {}
                        Err(err) => {
                            warn!(%job_id, task_id = %task.id, error = %err, "claim_suspended_io failed")
                        }
                    }
                }
            }
        });
    }
}

#[allow(clippy::too_many_arguments)]
async fn build_ok_envelope(
    state: &AppState,
    job_id: Uuid,
    task_id: &str,
    server: &str,
    call_id: &str,
    content: Value,
    latency_ms: u64,
    spill_preview_bytes: usize,
) -> ToolResultEnvelope {
    let serialized = serde_json::to_string(&content).unwrap_or_default();
    let byte_len = serialized.len();
    let max_bytes = state.mcp_bus.max_response_bytes(server);

    if byte_len <= max_bytes {
        return ToolResultEnvelope {
            call_id: call_id.to_owned(),
            status: ToolResultStatus::Ok,
            error_code: None,
            latency_ms,
            truncated: false,
            spill_key: None,
            content,
        };
    }

    let spill_key = normalize_spill_key(task_id, call_id);
    let mut redis = state.redis.clone();
    let cur_ver: u64 = redis
        .hget(l3_artifact(job_id, &spill_key), "version")
        .await
        .ok()
        .flatten()
        .unwrap_or(0);

    if let Err(err) = cas_commit_artifact(
        &mut redis,
        &state.pg,
        job_id,
        &spill_key,
        cur_ver,
        task_id,
        now_ms(),
        &serialized,
    )
    .await
    {
        warn!(%job_id, %task_id, %spill_key, error = %err, "failed to persist spilled MCP response");
    }

    let preview = utf8_safe_prefix(&serialized, spill_preview_bytes);
    let preview_with_note = format!(
        "{preview}\n... [SILICORE_MCP_SPILLED: {byte_len} bytes stored at artifact key=\"{spill_key}\"]"
    );

    ToolResultEnvelope {
        call_id: call_id.to_owned(),
        status: ToolResultStatus::Ok,
        error_code: None,
        latency_ms,
        truncated: true,
        spill_key: Some(spill_key),
        content: Value::String(preview_with_note),
    }
}

async fn record_and_maybe_resume(
    state: &AppState,
    job_id: Uuid,
    task: &TaskNode,
    attempt: u32,
    round: u8,
    cancel: &CancellationToken,
    envelope: ToolResultEnvelope,
) {
    let serialized = match serde_json::to_string(&envelope) {
        Ok(s) => s,
        Err(err) => {
            warn!(%job_id, task_id = %task.id, error = %err, "failed to serialize ToolResultEnvelope");
            return;
        }
    };

    let mut redis = state.redis.clone();
    let script = redis::Script::new(IO_BARRIER_RECORD_LUA);
    let remaining: i64 = match script
        .key(io_pending(job_id, &task.id))
        .key(io_results(job_id, &task.id))
        .arg(&envelope.call_id)
        .arg(&serialized)
        .invoke_async(&mut redis)
        .await
    {
        Ok(v) => v,
        Err(err) => {
            warn!(%job_id, task_id = %task.id, error = %err, "IO_BARRIER_RECORD_LUA failed");
            return;
        }
    };

    if remaining != 0 || cancel.is_cancelled() {
        return;
    }

    // This caller won the atomic fan-in barrier (`SCARD == 0`).
    state.io_barrier.remove(job_id, &task.id);
    let member = task_member(job_id, &task.id);
    let _: i64 = redis.zrem(IO_DEADLINES_KEY, &member).await.unwrap_or(0);

    // Load continuation state & ordered results BEFORE flipping state back to READY so the
    // dispatcher always sees the completed turn immediately.
    let mut cont = match load_continuation_state(&mut redis, job_id, &task.id).await {
        Ok(Some(c)) => c,
        Ok(None) => {
            warn!(%job_id, task_id = %task.id, "missing ContinuationState on barrier completion");
            return;
        }
        Err(err) => {
            warn!(%job_id, task_id = %task.id, error = %err, "failed to load ContinuationState");
            return;
        }
    };

    if cont.round != round || cont.attempt != attempt {
        debug!(%job_id, task_id = %task.id, "stale barrier completion ignored");
        return;
    }

    let raw_results: BTreeMap<String, String> = redis
        .hgetall(io_results(job_id, &task.id))
        .await
        .unwrap_or_default();
    let mut ordered_results = Vec::with_capacity(cont.pending_call_order.len());
    for cid in &cont.pending_call_order {
        if let Some(raw) = raw_results.get(cid)
            && let Ok(env) = serde_json::from_str::<ToolResultEnvelope>(raw)
        {
            ordered_results.push(env);
        }
    }

    let assistant_message = cont.pending_assistant_message.take().unwrap_or(Value::Null);
    cont.pending_call_order.clear();
    cont.turns.push(ContinuationTurn {
        round,
        assistant_message,
        tool_results: ordered_results,
    });

    if let Err(err) = save_continuation_state(&mut redis, job_id, &task.id, &cont).await {
        warn!(%job_id, task_id = %task.id, error = %err, "failed to save completed ContinuationTurn");
        return;
    }

    let _: () = redis::pipe()
        .atomic()
        .del(io_pending(job_id, &task.id))
        .del(io_results(job_id, &task.id))
        .query_async(&mut redis)
        .await
        .unwrap_or(());

    let claimed = match claim_suspended_io(
        &mut redis,
        job_id,
        &task.id,
        Some(attempt),
        Some(round),
        TaskState::Ready,
        true,
        true,
    )
    .await
    {
        Ok(c) => c,
        Err(err) => {
            warn!(%job_id, task_id = %task.id, error = %err, "failed to claim task back to READY");
            return;
        }
    };

    if !claimed {
        // Task was aborted or timed out while barrier was finalizing; clean up continuation.
        cleanup_task_io_state(&mut redis, &state.io_barrier, job_id, &task.id).await;
        return;
    }

    let capability: CapabilityClass = redis
        .hget::<_, _, Option<String>>(task_state(job_id, &task.id), "capability")
        .await
        .ok()
        .flatten()
        .and_then(|s| CapabilityClass::from_str(&s).ok())
        .unwrap_or(task.capability);

    let boosted_priority = task.priority.saturating_add(16);
    let score = runq_score(boosted_priority, now_ms());
    let _: () = redis
        .zadd(run_queue(capability), &member, score)
        .await
        .unwrap_or(());

    state.dispatch_notify.notify_waiters();
    debug!(
        %job_id,
        task_id = %task.id,
        %round,
        %attempt,
        %boosted_priority,
        "resumed task from SUSPENDED_IO"
    );
}
