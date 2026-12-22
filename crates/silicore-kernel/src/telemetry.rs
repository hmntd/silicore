use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Telemetry event category (`RFC-004 §2.4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventCategory {
    Job,
    Scheduler,
    Core,
    Memory,
    McpBus,
    Security,
}

/// Canonical kernel telemetry event types matching `schemas/telemetry-event.schema.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventType {
    JobAdmitted,
    JobCompleted,
    JobFailed,
    JobBudgetAborted,
    TaskStateChanged,
    TaskDispatched,
    TaskEscalated,
    CoreRegistered,
    CoreHeartbeatSummary,
    CoreDraining,
    CoreEvicted,
    L1Assembled,
    L3CasCommitted,
    L3CasConflict,
    RamPagedOut,
    RamPagedIn,
    McpCallStarted,
    McpCallCompleted,
    McpRateLimited,
    McpCircuitTransition,
    McpResponseSpilled,
    McpPermissionDenied,
    McpSchemaRejected,
    BudgetThresholdWarning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Severity {
    Debug,
    Info,
    Warn,
    Error,
    Critical,
}

/// Immutable kernel telemetry event matching `schemas/telemetry-event.schema.json`.
///
/// Nullable fields (`parent_span_id`, `job_id`, `task_id`, `worker_id`) are required
/// properties in the JSON Schema and therefore must always be serialized (as `null` when `None`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KernelTelemetryEvent {
    pub event_id: Uuid,
    pub seq_id: u64,
    pub timestamp_ms: u64,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub job_id: Option<Uuid>,
    pub task_id: Option<String>,
    pub worker_id: Option<Uuid>,
    pub category: EventCategory,
    pub event_type: EventType,
    pub severity: Severity,
    pub payload: Value,
}
