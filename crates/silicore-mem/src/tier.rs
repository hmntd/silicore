use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Maximum inline payload byte size permitted in L3 Redis before paging out to RAM (`RFC-001 §4.4`).
pub const L3_INLINE_MAX_BYTES: usize = 65_536;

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
