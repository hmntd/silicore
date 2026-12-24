use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Status of an individual MCP tool call recorded inside a continuation turn (`RFC-003 §5.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ToolResultStatus {
    Ok,
    Error,
}

/// Provider-neutral tool response envelope stored inside `turns_json` (`RFC-003 §5.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResultEnvelope {
    pub call_id: String,
    pub status: ToolResultStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    pub latency_ms: u64,
    pub truncated: bool,
    pub spill_key: Option<String>,
    pub content: Value,
}

/// Completed `SUSPENDED_IO` round appended to the task's continuation history (`RFC-003 §5.2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationTurn {
    pub round: u8,
    pub assistant_message: Value,
    pub tool_results: Vec<ToolResultEnvelope>,
}

/// Full continuation frame persisted at `silicore:job:{job_id}:cont:{task_id}` (`RFC-003 §5.1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuationState {
    pub round: u8,
    pub max_io_rounds: u8,
    pub attempt: u32,
    pub turns: Vec<ContinuationTurn>,
    pub pending_assistant_message: Option<Value>,
    pub pending_call_order: Vec<String>,
    pub suspended_at_ms: u64,
    pub deadline_ms: u64,
}

/// Normalizes a spilled MCP response artifact key (`sys.mcp_spill.{task_id}.{call_id}`) so it
/// strictly conforms to `^[a-z0-9_.:-]+$`.
pub fn normalize_spill_key(task_id: &str, call_id: &str) -> String {
    let raw = format!("sys.mcp_spill.{task_id}.{call_id}");
    raw.chars()
        .map(|ch| {
            let lower = ch.to_ascii_lowercase();
            if lower.is_ascii_lowercase()
                || lower.is_ascii_digit()
                || matches!(lower, '_' | '.' | ':' | '-')
            {
                lower
            } else {
                '_'
            }
        })
        .collect()
}

/// Returns the longest prefix of `s` of at most `max_bytes` ending on a valid UTF-8 boundary.
pub fn utf8_safe_prefix(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}
