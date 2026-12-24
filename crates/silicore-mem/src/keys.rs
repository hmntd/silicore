use silicore_dag::CapabilityClass;
use uuid::Uuid;

/// Global Redis Stream firehose for kernel telemetry events (`RFC-004 §2.2`).
pub const TELEMETRY_GLOBAL_STREAM: &str = "silicore:telemetry:events";

/// Monotonic integer sequence counter for deterministic UI ordering (`RFC-004 §2.2`).
pub const TELEMETRY_SEQ_KEY: &str = "silicore:telemetry:seq";

/// Global retry queue sorted by `ready_at_ms` (`v0.2.0`).
pub const RETRY_QUEUE_KEY: &str = "silicore:retryq";

/// Set of currently active (`RUNNING`) job UUID strings (`v0.2.0`).
pub const ACTIVE_JOBS_KEY: &str = "silicore:jobs:active";

/// Global sorted set of `"{job_id}:{task_id}"` members in `SUSPENDED_IO`, scored by `deadline_ms`.
pub const IO_DEADLINES_KEY: &str = "silicore:io_deadlines";

/// Atomic fan-in barrier script recording one completed MCP tool call (`RFC-003 §5.3`).
///
/// Returns:
/// - `-1` if `call_id` was not present in `pending` (stale, duplicate, aborted, or timed out).
/// - `>= 0` equal to remaining pending count (`0` means this caller won the fan-in barrier).
pub const IO_BARRIER_RECORD_LUA: &str = r#"-- KEYS[1]: silicore:job:{job_id}:io:{task_id}:pending
-- KEYS[2]: silicore:job:{job_id}:io:{task_id}:results
-- ARGV[1]: call_id
-- ARGV[2]: serialized ToolResultEnvelope JSON
local removed = redis.call("SREM", KEYS[1], ARGV[1])
if removed == 0 then
    return -1 -- Stale, duplicate, or already aborted/timed out
end
redis.call("HSET", KEYS[2], ARGV[1], ARGV[2])
return redis.call("SCARD", KEYS[1]) -- 0 means this caller won the fan-in barrier"#;

/// Atomic Redis Lua compare-and-swap commit script (`RFC-001 §4.3`).
pub const CAS_COMMIT_LUA: &str = r#"-- KEYS[1]: silicore:job:{job_id}:mem:{out_key}
-- ARGV[1]: expected_version (u64)
-- ARGV[2]: writer_task_id
-- ARGV[3]: updated_at_ms
-- ARGV[4]: token_count
-- ARGV[5]: tier ("L3" | "RAM")
-- ARGV[6]: payload

local current_ver = redis.call("HGET", KEYS[1], "version")
if not current_ver then
    current_ver = "0"
end

if tonumber(current_ver) ~= tonumber(ARGV[1]) then
    return { 0, tonumber(current_ver) } -- CAS CONFLICT
end

local next_ver = tonumber(current_ver) + 1
redis.call("HSET", KEYS[1],
    "version", next_ver,
    "writer_task_id", ARGV[2],
    "updated_at_ms", ARGV[3],
    "token_count", ARGV[4],
    "tier", ARGV[5],
    "payload", ARGV[6]
)

return { 1, next_ver } -- COMMIT OK"#;

/// `silicore:job:{job_id}:meta` (`RFC-001 §4.2`).
pub fn job_meta(job_id: Uuid) -> String {
    format!("silicore:job:{job_id}:meta")
}

/// `silicore:job:{job_id}:deps:{task_id}` (`RFC-001 §4.2`).
pub fn task_deps(job_id: Uuid, task_id: &str) -> String {
    format!("silicore:job:{job_id}:deps:{task_id}")
}

/// `silicore:job:{job_id}:task:{task_id}` (`RFC-001 §4.2`).
pub fn task_state(job_id: Uuid, task_id: &str) -> String {
    format!("silicore:job:{job_id}:task:{task_id}")
}

/// `silicore:job:{job_id}:mem:{key}` (`RFC-001 §4.2`).
pub fn l3_artifact(job_id: Uuid, key: &str) -> String {
    format!("silicore:job:{job_id}:mem:{key}")
}

/// `silicore:runq:{capability}` (`RFC-001 §4.2`).
pub fn run_queue(capability: CapabilityClass) -> String {
    format!("silicore:runq:{capability}")
}

/// `silicore:cores:pool:{capability}` (`RFC-002 §2.3`).
pub fn core_pool(capability: CapabilityClass) -> String {
    format!("silicore:cores:pool:{capability}")
}

/// `silicore:core:{worker_id}:meta` (`RFC-002 §2.3`).
pub fn core_meta(worker_id: Uuid) -> String {
    format!("silicore:core:{worker_id}:meta")
}

/// `silicore:core:{worker_id}:lease` (`RFC-002 §2.3`).
pub fn core_lease(worker_id: Uuid) -> String {
    format!("silicore:core:{worker_id}:lease")
}

/// `silicore:core:{worker_id}:affinity` (`RFC-002 §2.3`).
pub fn core_affinity(worker_id: Uuid) -> String {
    format!("silicore:core:{worker_id}:affinity")
}

/// `silicore:job:{job_id}:cont:{task_id}` (`RFC-003 §5.1`).
pub fn continuation_frame(job_id: Uuid, task_id: &str) -> String {
    format!("silicore:job:{job_id}:cont:{task_id}")
}

/// `silicore:job:{job_id}:io:{task_id}:pending` (`RFC-003 §5.1`).
pub fn io_pending(job_id: Uuid, task_id: &str) -> String {
    format!("silicore:job:{job_id}:io:{task_id}:pending")
}

/// `silicore:job:{job_id}:io:{task_id}:results` (`RFC-003 §5.1`).
pub fn io_results(job_id: Uuid, task_id: &str) -> String {
    format!("silicore:job:{job_id}:io:{task_id}:results")
}

/// `silicore:job:{job_id}:events` (`RFC-004 §2.2`).
pub fn job_events(job_id: Uuid) -> String {
    format!("silicore:job:{job_id}:events")
}

/// `silicore:mcp:server:{server_id}:state` (`RFC-003 §2.4`).
pub fn mcp_server_state(server_id: &str) -> String {
    format!("silicore:mcp:server:{server_id}:state")
}

/// `silicore:mcp:server:{server_id}:tools` (`RFC-003 §2.4`).
pub fn mcp_server_tools(server_id: &str) -> String {
    format!("silicore:mcp:server:{server_id}:tools")
}

/// `silicore:mcp:ratelimit:{server_id}` (`RFC-003 §3.1`).
pub fn mcp_ratelimit(server_id: &str) -> String {
    format!("silicore:mcp:ratelimit:{server_id}")
}

/// Alias for [`mcp_ratelimit`] (`silicore:mcp:ratelimit:{server_id}`).
pub fn mcp_rate_limit(server_id: &str) -> String {
    mcp_ratelimit(server_id)
}

/// Logical artifact key for spilled oversized MCP tool responses (`RFC-003 §4.3`).
pub fn mcp_spill_key(task_id: &str, call_id: &str) -> String {
    format!("sys.mcp_spill.{task_id}.{call_id}")
}

/// Set of `"{job_id}:{task_id}"` members currently held by `worker_id` for O(k) reclamation.
pub fn core_running(worker_id: Uuid) -> String {
    format!("silicore:core:{worker_id}:running")
}

/// FIFO list holding serialized `L1Frame` payloads dispatched to `worker_id`.
pub fn core_inbox(worker_id: Uuid) -> String {
    format!("silicore:core:{worker_id}:inbox")
}

/// Hash mapping `task_id` -> serialized `TaskNode` JSON for a job.
pub fn job_nodes(job_id: Uuid) -> String {
    format!("silicore:job:{job_id}:nodes")
}

/// Set of direct downstream child task IDs depending on `task_id`.
pub fn job_children(job_id: Uuid, task_id: &str) -> String {
    format!("silicore:job:{job_id}:children:{task_id}")
}

/// Set of committed L3/RAM artifact keys belonging to `job_id`.
pub fn job_mem_keys(job_id: Uuid) -> String {
    format!("silicore:job:{job_id}:mem_keys")
}
