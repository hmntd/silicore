use std::collections::{BTreeMap, BTreeSet};

use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use silicore_dag::TaskNode;
use silicore_mcp::{McpBusConfig, McpToolDefinition, is_tool_permitted};
use sqlx::PgPool;
use thiserror::Error;
use uuid::Uuid;

use crate::continuation::{ContinuationState, ContinuationTurn};
use crate::keys::{
    CAS_COMMIT_LUA, continuation_frame, job_mem_keys, l3_artifact, mcp_server_tools,
};
use crate::tier::{
    AssemblyError, L1AssemblyReport, L1Frame, L1ToolSchema, L3_INLINE_MAX_BYTES, L3MemoryRecord,
    MemoryTier, RamPageInMetric, ResolvedSlice, assemble_l1_from_resolved_with_report,
    estimate_tokens,
};

#[derive(Debug, Error)]
pub enum MemoryStoreError {
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),

    #[error("postgres error: {0}")]
    Sqlx(#[from] sqlx::Error),

    #[error("invalid stored metadata: {0}")]
    InvalidData(String),
}

/// Result of executing `CAS_COMMIT_LUA` against Redis L3 (`RFC-001 §4.3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CasCommitOutcome {
    Committed { version: u64 },
    Conflict { actual_version: u64 },
}

/// Atomically commits an artifact via `CAS_COMMIT_LUA` and pages payloads >64 KB to PostgreSQL.
///
/// The Lua CAS check runs first so conflicting writes never insert orphan rows into
/// `silicore_artifacts`.
#[allow(clippy::too_many_arguments)]
pub async fn cas_commit_artifact(
    redis: &mut ConnectionManager,
    pg: &PgPool,
    job_id: Uuid,
    key: &str,
    expected_version: u64,
    writer_task_id: &str,
    updated_at_ms: u64,
    raw_payload: &str,
) -> Result<CasCommitOutcome, MemoryStoreError> {
    let is_ram = raw_payload.len() > L3_INLINE_MAX_BYTES;
    let tier = if is_ram {
        MemoryTier::Ram
    } else {
        MemoryTier::L3
    };
    let next_ver_guess = expected_version.saturating_add(1);
    let redis_payload = if is_ram {
        L3MemoryRecord::ram_pointer_uri(job_id, key, next_ver_guess)
    } else {
        raw_payload.to_owned()
    };
    let token_count = estimate_tokens(raw_payload);
    let redis_key = l3_artifact(job_id, key);

    let script = redis::Script::new(CAS_COMMIT_LUA);
    let result: Vec<i64> = script
        .key(&redis_key)
        .arg(expected_version)
        .arg(writer_task_id)
        .arg(updated_at_ms)
        .arg(token_count)
        .arg(tier.as_str())
        .arg(&redis_payload)
        .invoke_async(redis)
        .await?;

    if result.len() != 2 {
        return Err(MemoryStoreError::InvalidData(format!(
            "unexpected CAS_COMMIT_LUA return value: {result:?}"
        )));
    }

    let ok_flag = result[0];
    let version = u64::try_from(result[1])
        .map_err(|_| MemoryStoreError::InvalidData(format!("negative version: {}", result[1])))?;

    if ok_flag == 0 {
        return Ok(CasCommitOutcome::Conflict {
            actual_version: version,
        });
    }

    if is_ram {
        let token_count_i32 = i32::try_from(token_count).unwrap_or(i32::MAX);
        sqlx::query(
            r#"
            INSERT INTO silicore_artifacts
                (job_id, artifact_key, version, writer_task_id, token_count, payload)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (job_id, artifact_key, version)
            DO UPDATE SET
                writer_task_id = EXCLUDED.writer_task_id,
                token_count = EXCLUDED.token_count,
                payload = EXCLUDED.payload
            "#,
        )
        .bind(job_id)
        .bind(key)
        .bind(version as i64)
        .bind(writer_task_id)
        .bind(token_count_i32)
        .bind(raw_payload)
        .execute(pg)
        .await?;
    }

    let mem_keys_key = job_mem_keys(job_id);
    let _: () = redis.sadd(mem_keys_key, key).await?;

    Ok(CasCommitOutcome::Committed { version })
}

/// Seeds an `initial_context` entry at version 1 (`writer_task_id = "__initial_context__"`).
pub async fn seed_initial_artifact(
    redis: &mut ConnectionManager,
    pg: &PgPool,
    job_id: Uuid,
    key: &str,
    updated_at_ms: u64,
    raw_payload: &str,
) -> Result<u64, MemoryStoreError> {
    match cas_commit_artifact(
        redis,
        pg,
        job_id,
        key,
        0,
        "__initial_context__",
        updated_at_ms,
        raw_payload,
    )
    .await?
    {
        CasCommitOutcome::Committed { version } => Ok(version),
        CasCommitOutcome::Conflict { actual_version } => Ok(actual_version),
    }
}

/// Fetches a paged-out artifact payload from PostgreSQL (`silicore_artifacts`).
pub async fn page_in_artifact(
    pg: &PgPool,
    job_id: Uuid,
    key: &str,
    version: u64,
) -> Result<Option<String>, MemoryStoreError> {
    let row: Option<(String,)> = sqlx::query_as(
        r#"
        SELECT payload
        FROM silicore_artifacts
        WHERE job_id = $1 AND artifact_key = $2 AND version = $3
        "#,
    )
    .bind(job_id)
    .bind(key)
    .bind(version as i64)
    .fetch_optional(pg)
    .await?;

    Ok(row.map(|(payload,)| payload))
}

/// Loads the persisted [`ContinuationState`] hash at `silicore:job:{job_id}:cont:{task_id}`.
pub async fn load_continuation_state(
    redis: &mut ConnectionManager,
    job_id: Uuid,
    task_id: &str,
) -> Result<Option<ContinuationState>, MemoryStoreError> {
    let key = continuation_frame(job_id, task_id);
    let raw: BTreeMap<String, String> = redis.hgetall(&key).await?;
    if raw.is_empty() {
        return Ok(None);
    }

    let round = raw.get("round").and_then(|v| v.parse().ok()).unwrap_or(0);
    let max_io_rounds = raw
        .get("max_io_rounds")
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let attempt = raw.get("attempt").and_then(|v| v.parse().ok()).unwrap_or(1);
    let turns: Vec<ContinuationTurn> = raw
        .get("turns_json")
        .map(|s| {
            serde_json::from_str(s)
                .map_err(|e| MemoryStoreError::InvalidData(format!("invalid turns_json: {e}")))
        })
        .transpose()?
        .unwrap_or_default();
    let pending_assistant_message: Option<serde_json::Value> = raw
        .get("pending_assistant_message_json")
        .filter(|s| !s.is_empty())
        .map(|s| {
            serde_json::from_str(s).map_err(|e| {
                MemoryStoreError::InvalidData(format!(
                    "invalid pending_assistant_message_json: {e}"
                ))
            })
        })
        .transpose()?;
    let pending_call_order: Vec<String> = raw
        .get("pending_call_order_json")
        .filter(|s| !s.is_empty())
        .map(|s| {
            serde_json::from_str(s).map_err(|e| {
                MemoryStoreError::InvalidData(format!("invalid pending_call_order_json: {e}"))
            })
        })
        .transpose()?
        .unwrap_or_default();
    let suspended_at_ms = raw
        .get("suspended_at_ms")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let deadline_ms = raw
        .get("deadline_ms")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    Ok(Some(ContinuationState {
        round,
        max_io_rounds,
        attempt,
        turns,
        pending_assistant_message,
        pending_call_order,
        suspended_at_ms,
        deadline_ms,
    }))
}

/// Persists [`ContinuationState`] to `silicore:job:{job_id}:cont:{task_id}` (`RFC-003 §5.1`).
pub async fn save_continuation_state(
    redis: &mut ConnectionManager,
    job_id: Uuid,
    task_id: &str,
    state: &ContinuationState,
) -> Result<(), MemoryStoreError> {
    let key = continuation_frame(job_id, task_id);
    let turns_json = serde_json::to_string(&state.turns)
        .map_err(|e| MemoryStoreError::InvalidData(format!("serialize turns: {e}")))?;
    let pending_assistant_json = match &state.pending_assistant_message {
        Some(v) => serde_json::to_string(v).map_err(|e| {
            MemoryStoreError::InvalidData(format!("serialize pending_assistant_message: {e}"))
        })?,
        None => String::new(),
    };
    let pending_order_json = serde_json::to_string(&state.pending_call_order)
        .map_err(|e| MemoryStoreError::InvalidData(format!("serialize pending_call_order: {e}")))?;

    let _: () = redis::pipe()
        .atomic()
        .hset_multiple(
            &key,
            &[
                ("round", state.round.to_string()),
                ("max_io_rounds", state.max_io_rounds.to_string()),
                ("attempt", state.attempt.to_string()),
                ("turns_json", turns_json),
                ("pending_assistant_message_json", pending_assistant_json),
                ("pending_call_order_json", pending_order_json),
                ("suspended_at_ms", state.suspended_at_ms.to_string()),
                ("deadline_ms", state.deadline_ms.to_string()),
            ],
        )
        .query_async(redis)
        .await?;

    Ok(())
}

/// Loads required/optional `memory_reads` from L3/RAM, injects allowlisted MCP tool schemas
/// and `SUSPENDED_IO` continuation turns from Redis, captures `expected_write_versions`,
/// and returns both the bounded `L1Frame` and assembly telemetry metrics (`RFC-002 §4.2`).
#[allow(clippy::too_many_arguments)]
pub async fn assemble_l1_frame_with_report(
    redis: &mut ConnectionManager,
    pg: &PgPool,
    job_id: Uuid,
    task: &TaskNode,
    attempt: u32,
    max_l1_tokens: u32,
    reserved_output_tokens: u32,
    mcp_config: Option<&McpBusConfig>,
) -> Result<L1AssemblyReport, AssemblyError> {
    let mut allowed_tools = Vec::new();
    if !task.mcp_permissions.is_empty() {
        let mut servers: BTreeSet<&str> = BTreeSet::new();
        for entry in &task.mcp_permissions {
            if let Some((server_id, _)) = entry.split_once(':')
                && !server_id.is_empty()
            {
                servers.insert(server_id);
            }
        }

        for server_id in servers {
            let tools_key = mcp_server_tools(server_id);
            let cached: BTreeMap<String, String> = redis
                .hgetall(&tools_key)
                .await
                .map_err(|e| AssemblyError::Storage(e.to_string()))?;

            let server_cfg =
                mcp_config.and_then(|cfg| cfg.servers.iter().find(|s| s.server_id == server_id));

            for (_tool_name, raw_json) in cached {
                let tool: McpToolDefinition = serde_json::from_str(&raw_json).map_err(|e| {
                    AssemblyError::Storage(format!(
                        "invalid cached tool definition on {tools_key}: {e}"
                    ))
                })?;

                let requires_explicit_grant = server_cfg
                    .and_then(|cfg| cfg.tool_policies.get(&tool.name))
                    .map(|policy| policy.requires_explicit_grant)
                    .unwrap_or(false);

                if is_tool_permitted(
                    &task.mcp_permissions,
                    server_id,
                    &tool.name,
                    requires_explicit_grant,
                ) {
                    allowed_tools.push(L1ToolSchema {
                        server: server_id.to_owned(),
                        name: tool.name,
                        description: tool.description,
                        input_schema: tool.input_schema,
                    });
                }
            }
        }

        allowed_tools.sort_by(|a, b| a.server.cmp(&b.server).then_with(|| a.name.cmp(&b.name)));
    }

    let mut resolved_reads = BTreeMap::new();
    let mut paged_in_keys = Vec::new();
    let mut l3_read_count = 0usize;

    for slice_ref in &task.memory_reads {
        let key = l3_artifact(job_id, &slice_ref.key);
        let meta: BTreeMap<String, String> = redis
            .hgetall(&key)
            .await
            .map_err(|e| AssemblyError::Storage(e.to_string()))?;

        if meta.is_empty() {
            continue;
        }

        let version: u64 = meta
            .get("version")
            .ok_or_else(|| AssemblyError::Storage(format!("missing version on {key}")))?
            .parse()
            .map_err(|e| AssemblyError::Storage(format!("invalid version on {key}: {e}")))?;

        let tier = meta.get("tier").map(String::as_str).unwrap_or("L3");
        let payload = if tier == MemoryTier::Ram.as_str() {
            let paged = page_in_artifact(pg, job_id, &slice_ref.key, version)
                .await
                .map_err(|e| AssemblyError::Storage(e.to_string()))?
                .ok_or_else(|| {
                    AssemblyError::Storage(format!(
                        "RAM artifact missing in Postgres: job={job_id} key={} v={version}",
                        slice_ref.key
                    ))
                })?;
            paged_in_keys.push(RamPageInMetric {
                key: slice_ref.key.clone(),
                version,
                byte_size: paged.len(),
                token_count: estimate_tokens(&paged),
            });
            paged
        } else {
            l3_read_count += 1;
            meta.get("payload").cloned().unwrap_or_default()
        };

        resolved_reads.insert(slice_ref.key.clone(), ResolvedSlice { version, payload });
    }

    let mut expected_write_versions = BTreeMap::new();
    for out_key in &task.memory_writes {
        let key = l3_artifact(job_id, out_key);
        let ver: Option<u64> = redis
            .hget(&key, "version")
            .await
            .map_err(|e| AssemblyError::Storage(e.to_string()))?;
        expected_write_versions.insert(out_key.clone(), ver.unwrap_or(0));
    }

    let continuation: Vec<ContinuationTurn> = {
        let cont_key = continuation_frame(job_id, &task.id);
        let turns_raw: Option<String> = redis
            .hget(&cont_key, "turns_json")
            .await
            .map_err(|e| AssemblyError::Storage(e.to_string()))?;
        match turns_raw {
            Some(raw) if !raw.is_empty() => serde_json::from_str(&raw).map_err(|e| {
                AssemblyError::Storage(format!(
                    "invalid continuation turns_json on {cont_key}: {e}"
                ))
            })?,
            _ => Vec::new(),
        }
    };

    let mut report = assemble_l1_from_resolved_with_report(
        job_id,
        task,
        attempt,
        max_l1_tokens,
        reserved_output_tokens,
        &resolved_reads,
        expected_write_versions,
        allowed_tools,
        continuation,
    )?;
    report.paged_in_keys = paged_in_keys;
    report.l3_read_count = l3_read_count;
    Ok(report)
}

/// Loads required/optional `memory_reads` from L3/RAM, injects allowlisted MCP tool schemas
/// and `SUSPENDED_IO` continuation turns from Redis, captures `expected_write_versions`,
/// and builds a bounded `L1Frame` (`RFC-002 §4.2`).
#[allow(clippy::too_many_arguments)]
pub async fn assemble_l1_frame(
    redis: &mut ConnectionManager,
    pg: &PgPool,
    job_id: Uuid,
    task: &TaskNode,
    attempt: u32,
    max_l1_tokens: u32,
    reserved_output_tokens: u32,
    mcp_config: Option<&McpBusConfig>,
) -> Result<L1Frame, AssemblyError> {
    assemble_l1_frame_with_report(
        redis,
        pg,
        job_id,
        task,
        attempt,
        max_l1_tokens,
        reserved_output_tokens,
        mcp_config,
    )
    .await
    .map(|report| report.frame)
}
