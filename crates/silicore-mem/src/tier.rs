use std::collections::BTreeMap;
use std::fmt;

use crate::continuation::ContinuationTurn;
use serde::{Deserialize, Serialize};
use silicore_dag::TaskNode;
use thiserror::Error;

use uuid::Uuid;

/// Maximum inline payload byte size permitted in L3 Redis before paging out to RAM (`RFC-001 §4.4`).
pub const L3_INLINE_MAX_BYTES: usize = 65_536;

/// Fixed token overhead reserved for the kernel system framing header (`RFC-002 §4.1`).
///
/// Paired with [`estimate_tokens`], this provides deterministic budget accounting
/// until a model-specific tokenizer (e.g., `tiktoken`) replaces the estimator.
pub const SYSTEM_HEADER_TOKENS: usize = 128;

/// Memory tier identifiers (`RFC-001 §4.1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MemoryTier {
    L1,
    L3,
    Ram,
}

impl MemoryTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::L1 => "L1",
            Self::L3 => "L3",
            Self::Ram => "RAM",
        }
    }
}

impl fmt::Display for MemoryTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Deterministic whitespace-based token count approximation.
///
/// Intentionally avoids heavy tokenizer dependencies in `v0.2.0` so L1 budget
/// enforcement and tests are fast and repeatable; swap with `tiktoken` in a
/// later milestone if exact BPE counts are required.
pub fn estimate_tokens(text: &str) -> usize {
    text.split_whitespace().count()
}

/// Versioned record stored in `silicore:job:{job_id}:mem:{key}` (`RFC-001 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct L3MemoryRecord {
    pub version: u64,
    pub writer_task_id: String,
    pub updated_at_ms: u64,
    pub token_count: usize,
    pub tier: MemoryTier,
    pub payload: String,
}

impl L3MemoryRecord {
    /// Returns `true` when the payload exceeds `L3_INLINE_MAX_BYTES` and must be paged out to RAM.
    pub fn should_page_out(&self) -> bool {
        self.payload.len() > L3_INLINE_MAX_BYTES
    }

    /// Formats the PostgreSQL pointer URI stored in Redis when `tier == MemoryTier::Ram` (`RFC-001 §4.4`).
    pub fn ram_pointer_uri(job_id: Uuid, key: &str, version: u64) -> String {
        format!("pg://artifacts/{job_id}/{key}/{version}")
    }
}

/// Bounded memory slice injected into a worker core's L1 frame (`RFC-002 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct L1Slice {
    pub key: String,
    pub version: u64,
    pub content: String,
}

/// Allowlisted MCP tool schema injected into a worker core's L1 frame (`RFC-002 §4.1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct L1ToolSchema {
    pub server: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub input_schema: serde_json::Value,
}

/// Self-contained execution frame dispatched by the kernel MMU to a worker core (`RFC-002 §4.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct L1Frame {
    pub job_id: Uuid,
    pub task_id: String,
    pub attempt: u32,
    pub instruction: String,
    pub slices: Vec<L1Slice>,
    #[serde(default)]
    pub allowed_tools: Vec<L1ToolSchema>,
    #[serde(default)]
    pub continuation: Vec<ContinuationTurn>,
    pub read_versions: BTreeMap<String, u64>,
    pub expected_write_versions: BTreeMap<String, u64>,
    pub max_output_tokens: u32,
}

/// Estimates token cost `B_tools` for serialized allowlisted MCP tool schemas.
pub fn estimate_tools_tokens(allowed_tools: &[L1ToolSchema]) -> usize {
    if allowed_tools.is_empty() {
        return 0;
    }
    serde_json::to_string_pretty(allowed_tools)
        .map(|json| estimate_tokens(&json))
        .unwrap_or(0)
}

/// Estimates token cost `B_cont` for serialized `SUSPENDED_IO` continuation turns.
pub fn estimate_continuation_tokens(continuation: &[ContinuationTurn]) -> usize {
    if continuation.is_empty() {
        return 0;
    }
    serde_json::to_string_pretty(continuation)
        .map(|json| estimate_tokens(&json))
        .unwrap_or(0)
}

/// Resolved raw slice fetched from L3 Redis or paged in from PostgreSQL RAM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSlice {
    pub version: u64,
    pub payload: String,
}

/// Errors returned during deterministic L1 context assembly (`RFC-002 §4`).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AssemblyError {
    #[error(
        "ERR_L1_OVERFLOW: static tokens ({static_tokens}) + reserved output ({reserved_output_tokens}) exceed max_l1_tokens ({max_l1_tokens})"
    )]
    ContextBudgetExceeded {
        static_tokens: usize,
        reserved_output_tokens: usize,
        max_l1_tokens: usize,
    },

    #[error("required memory slice {0:?} is missing from L3 and RAM")]
    MissingRequiredSlice(String),

    #[error("storage error during L1 assembly: {0}")]
    Storage(String),
}

/// Metadata recorded when an artifact is paged in from PostgreSQL RAM during L1 assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RamPageInMetric {
    pub key: String,
    pub version: u64,
    pub byte_size: usize,
    pub token_count: usize,
}

/// Telemetry-rich output returned by [`assemble_l1_from_resolved_with_report`] and
/// [`crate::store::assemble_l1_frame_with_report`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct L1AssemblyReport {
    pub frame: L1Frame,
    pub total_tokens: usize,
    pub truncated_tokens: usize,
    pub paged_in_keys: Vec<RamPageInMetric>,
    pub l3_read_count: usize,
}

/// Pure deterministic L1 frame assembler following `RFC-002 §4.1–4.3`, returning token and
/// truncation telemetry alongside the bounded frame.
#[allow(clippy::too_many_arguments)]
pub fn assemble_l1_from_resolved_with_report(
    job_id: Uuid,
    task: &TaskNode,
    attempt: u32,
    max_l1_tokens: u32,
    reserved_output_tokens: u32,
    resolved_reads: &BTreeMap<String, ResolvedSlice>,
    expected_write_versions: BTreeMap<String, u64>,
    mut allowed_tools: Vec<L1ToolSchema>,
    continuation: Vec<ContinuationTurn>,
) -> Result<L1AssemblyReport, AssemblyError> {
    allowed_tools.sort_by(|a, b| a.server.cmp(&b.server).then_with(|| a.name.cmp(&b.name)));

    let static_tokens = SYSTEM_HEADER_TOKENS
        + estimate_tokens(&task.instruction)
        + estimate_tools_tokens(&allowed_tools)
        + estimate_continuation_tokens(&continuation);
    let total_static = static_tokens.saturating_add(reserved_output_tokens as usize);
    let max_l1 = max_l1_tokens as usize;

    if total_static > max_l1 {
        return Err(AssemblyError::ContextBudgetExceeded {
            static_tokens,
            reserved_output_tokens: reserved_output_tokens as usize,
            max_l1_tokens: max_l1,
        });
    }

    let mut remaining_budget = max_l1 - total_static;
    let mut read_versions = BTreeMap::new();
    let mut slices = Vec::with_capacity(task.memory_reads.len());
    let mut slice_tokens = 0usize;
    let mut truncated_tokens = 0usize;

    for slice_ref in &task.memory_reads {
        let Some(resolved) = resolved_reads.get(&slice_ref.key) else {
            if slice_ref.required {
                return Err(AssemblyError::MissingRequiredSlice(slice_ref.key.clone()));
            }
            continue;
        };

        read_versions.insert(slice_ref.key.clone(), resolved.version);
        let slice_cap = (slice_ref.max_tokens as usize).min(remaining_budget);
        if slice_cap == 0 {
            break;
        }

        let (bounded_text, omitted) = truncate_deterministic(
            &slice_ref.key,
            resolved.version,
            &resolved.payload,
            slice_cap,
        );
        let used_tokens = estimate_tokens(&bounded_text);
        remaining_budget = remaining_budget.saturating_sub(used_tokens);
        slice_tokens = slice_tokens.saturating_add(used_tokens);
        truncated_tokens = truncated_tokens.saturating_add(omitted);

        slices.push(L1Slice {
            key: slice_ref.key.clone(),
            version: resolved.version,
            content: bounded_text,
        });
    }

    Ok(L1AssemblyReport {
        frame: L1Frame {
            job_id,
            task_id: task.id.clone(),
            attempt,
            instruction: task.instruction.clone(),
            slices,
            allowed_tools,
            continuation,
            read_versions,
            expected_write_versions,
            max_output_tokens: reserved_output_tokens,
        },
        total_tokens: static_tokens.saturating_add(slice_tokens),
        truncated_tokens,
        paged_in_keys: Vec::new(),
        l3_read_count: 0,
    })
}

/// Pure deterministic L1 frame assembler following `RFC-002 §4.1–4.3`.
#[allow(clippy::too_many_arguments)]
pub fn assemble_l1_from_resolved(
    job_id: Uuid,
    task: &TaskNode,
    attempt: u32,
    max_l1_tokens: u32,
    reserved_output_tokens: u32,
    resolved_reads: &BTreeMap<String, ResolvedSlice>,
    expected_write_versions: BTreeMap<String, u64>,
    allowed_tools: Vec<L1ToolSchema>,
    continuation: Vec<ContinuationTurn>,
) -> Result<L1Frame, AssemblyError> {
    assemble_l1_from_resolved_with_report(
        job_id,
        task,
        attempt,
        max_l1_tokens,
        reserved_output_tokens,
        resolved_reads,
        expected_write_versions,
        allowed_tools,
        continuation,
    )
    .map(|report| report.frame)
}

/// Deterministically truncates `content` to at most `max_tokens` whitespace-delimited tokens
/// by preserving the first 60% and last 40% tokens separated by an explicit MMU marker (`RFC-002 §4.3`).
///
/// Returns `(bounded_content, omitted_token_count)`.
pub fn truncate_deterministic(
    key: &str,
    version: u64,
    content: &str,
    max_tokens: usize,
) -> (String, usize) {
    let tokens: Vec<&str> = content.split_whitespace().collect();
    if tokens.len() <= max_tokens {
        return (content.to_owned(), 0);
    }

    let head_count = (max_tokens * 60) / 100;
    let tail_count = max_tokens - head_count;
    let omitted = tokens.len() - max_tokens;

    let marker = format!(
        "... [SILICORE_MMU_TRUNCATED: omitted {omitted} tokens of key=\"{key}\" v{version}] ..."
    );

    let mut parts = Vec::with_capacity(3);
    if head_count > 0 {
        parts.push(tokens[..head_count].join(" "));
    }
    parts.push(marker);
    if tail_count > 0 {
        parts.push(tokens[tokens.len() - tail_count..].join(" "));
    }

    (parts.join(" "), omitted)
}
