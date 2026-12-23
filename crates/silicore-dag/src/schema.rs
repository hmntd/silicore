use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Target heterogeneous core pool required to execute a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityClass {
    Reasoning,
    FastExtract,
    CodeGen,
    McpIo,
    LocalEmbed,
}

impl CapabilityClass {
    pub const ALL: [Self; 5] = [
        Self::Reasoning,
        Self::FastExtract,
        Self::CodeGen,
        Self::McpIo,
        Self::LocalEmbed,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reasoning => "reasoning",
            Self::FastExtract => "fast_extract",
            Self::CodeGen => "code_gen",
            Self::McpIo => "mcp_io",
            Self::LocalEmbed => "local_embed",
        }
    }
}

impl FromStr for CapabilityClass {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "reasoning" => Ok(Self::Reasoning),
            "fast_extract" => Ok(Self::FastExtract),
            "code_gen" => Ok(Self::CodeGen),
            "mcp_io" => Ok(Self::McpIo),
            "local_embed" => Ok(Self::LocalEmbed),
            other => Err(format!("unknown capability class: {other:?}")),
        }
    }
}

impl fmt::Display for CapabilityClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Deterministic scheduler task lifecycle states (`RFC-001 §3.1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskState {
    Pending,
    Ready,
    Running,
    SuspendedIo,
    RetryWait,
    Completed,
    Failed,
    Cancelled,
}

impl TaskState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Ready => "READY",
            Self::Running => "RUNNING",
            Self::SuspendedIo => "SUSPENDED_IO",
            Self::RetryWait => "RETRY_WAIT",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TaskState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "PENDING" => Ok(Self::Pending),
            "READY" => Ok(Self::Ready),
            "RUNNING" => Ok(Self::Running),
            "SUSPENDED_IO" => Ok(Self::SuspendedIo),
            "RETRY_WAIT" => Ok(Self::RetryWait),
            "COMPLETED" => Ok(Self::Completed),
            "FAILED" => Ok(Self::Failed),
            "CANCELLED" => Ok(Self::Cancelled),
            other => Err(format!("unknown task state: {other:?}")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GlobalBudget {
    pub max_tokens: u64,
    pub max_wall_time_ms: u64,
    pub max_cost_usd: f64,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySliceRef {
    pub key: String,
    pub max_tokens: u32,
    #[serde(default = "default_true")]
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    pub max_attempts: u8,
    pub backoff_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalate_capability: Option<CapabilityClass>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 2,
            backoff_ms: 500,
            escalate_capability: None,
        }
    }
}

fn default_priority() -> u8 {
    100
}

fn default_timeout_ms() -> u64 {
    30_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskNode {
    pub id: String,
    pub capability: CapabilityClass,
    #[serde(default = "default_priority")]
    pub priority: u8,
    pub depends_on: Vec<String>,
    pub instruction: String,
    pub memory_reads: Vec<MemorySliceRef>,
    pub memory_writes: Vec<String>,
    #[serde(default)]
    pub mcp_permissions: Vec<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub retry_policy: RetryPolicy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDag {
    pub job_id: Uuid,
    pub goal: String,
    #[serde(default)]
    pub initial_context: BTreeMap<String, Value>,
    pub global_budget: GlobalBudget,
    pub nodes: Vec<TaskNode>,
}
