use std::env;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use silicore_mem::{TELEMETRY_GLOBAL_STREAM, TELEMETRY_SEQ_KEY, job_events};
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::warn;
use uuid::Uuid;

use crate::metrics::KernelMetrics;
use crate::state::now_ms;

/// Bounded in-memory queue capacity for non-blocking hot-path telemetry emission.
pub const TELEMETRY_CHANNEL_CAPACITY: usize = 4096;

/// Bounded in-memory broadcast channel capacity for low-latency SSE fan-out.
pub const TELEMETRY_BROADCAST_CAPACITY: usize = 2048;

/// Approximate maximum length of the global Redis Streams firehose (`RFC-004 §2.2`).
pub const TELEMETRY_GLOBAL_MAXLEN: usize = 10_000;

/// Retention TTL (seconds) applied to `silicore:job:{job_id}:events` once a job terminates.
pub const TELEMETRY_JOB_EVENTS_TTL_SECS: i64 = 86_400;

const MAX_BATCH_SIZE: usize = 64;

const SENSITIVE_KEYS: &[&str] = &[
    "prompt",
    "content",
    "arguments",
    "payload",
    "authorization",
    "headers",
    "secret",
    "api_key",
    "token",
    "password",
    "raw_payload",
];

static SPAN_COUNTER: AtomicU64 = AtomicU64::new(1);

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

impl EventCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Job => "JOB",
            Self::Scheduler => "SCHEDULER",
            Self::Core => "CORE",
            Self::Memory => "MEMORY",
            Self::McpBus => "MCP_BUS",
            Self::Security => "SECURITY",
        }
    }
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

impl EventType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::JobAdmitted => "JOB_ADMITTED",
            Self::JobCompleted => "JOB_COMPLETED",
            Self::JobFailed => "JOB_FAILED",
            Self::JobBudgetAborted => "JOB_BUDGET_ABORTED",
            Self::TaskStateChanged => "TASK_STATE_CHANGED",
            Self::TaskDispatched => "TASK_DISPATCHED",
            Self::TaskEscalated => "TASK_ESCALATED",
            Self::CoreRegistered => "CORE_REGISTERED",
            Self::CoreHeartbeatSummary => "CORE_HEARTBEAT_SUMMARY",
            Self::CoreDraining => "CORE_DRAINING",
            Self::CoreEvicted => "CORE_EVICTED",
            Self::L1Assembled => "L1_ASSEMBLED",
            Self::L3CasCommitted => "L3_CAS_COMMITTED",
            Self::L3CasConflict => "L3_CAS_CONFLICT",
            Self::RamPagedOut => "RAM_PAGED_OUT",
            Self::RamPagedIn => "RAM_PAGED_IN",
            Self::McpCallStarted => "MCP_CALL_STARTED",
            Self::McpCallCompleted => "MCP_CALL_COMPLETED",
            Self::McpRateLimited => "MCP_RATE_LIMITED",
            Self::McpCircuitTransition => "MCP_CIRCUIT_TRANSITION",
            Self::McpResponseSpilled => "MCP_RESPONSE_SPILLED",
            Self::McpPermissionDenied => "MCP_PERMISSION_DENIED",
            Self::McpSchemaRejected => "MCP_SCHEMA_REJECTED",
            Self::BudgetThresholdWarning => "BUDGET_THRESHOLD_WARNING",
        }
    }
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

impl Severity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
            Self::Critical => "CRITICAL",
        }
    }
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

/// Unsequenced telemetry event enqueued onto [`TelemetryEmitter`].
#[derive(Debug, Clone)]
pub struct TelemetryDraft {
    pub event_id: Uuid,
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

impl TelemetryDraft {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        trace_id: String,
        span_id: String,
        parent_span_id: Option<String>,
        job_id: Option<Uuid>,
        task_id: Option<String>,
        worker_id: Option<Uuid>,
        category: EventCategory,
        event_type: EventType,
        severity: Severity,
        payload: Value,
    ) -> Self {
        Self {
            event_id: Uuid::now_v7(),
            timestamp_ms: now_ms(),
            trace_id,
            span_id,
            parent_span_id,
            job_id,
            task_id,
            worker_id,
            category,
            event_type,
            severity,
            payload,
        }
    }

    fn into_event(self, seq_id: u64) -> KernelTelemetryEvent {
        KernelTelemetryEvent {
            event_id: self.event_id,
            seq_id,
            timestamp_ms: self.timestamp_ms,
            trace_id: self.trace_id,
            span_id: self.span_id,
            parent_span_id: self.parent_span_id,
            job_id: self.job_id,
            task_id: self.task_id,
            worker_id: self.worker_id,
            category: self.category,
            event_type: self.event_type,
            severity: self.severity,
            payload: self.payload,
        }
    }
}

/// Internal command queued on the bounded telemetry channel.
#[derive(Debug)]
pub enum TelemetryCommand {
    Event(TelemetryDraft),
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

#[derive(Debug, Clone)]
pub struct JobTraceContext {
    pub trace_id: String,
    pub root_span_id: String,
    pub started_at_ms: u64,
    pub node_count: usize,
}

/// Generates a non-zero W3C Trace Context `trace_id` (32 lowercase hex chars).
pub fn new_trace_id() -> String {
    let raw = Uuid::now_v7().as_simple().to_string();
    if raw.bytes().all(|b| b == b'0') {
        "00000000000000000000000000000001".to_owned()
    } else {
        raw
    }
}

/// Generates a non-zero W3C Trace Context `span_id` (16 lowercase hex chars).
pub fn new_span_id() -> String {
    let uuid_low = u128::from_be_bytes(*Uuid::now_v7().as_bytes()) as u64;
    let seq = SPAN_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut z = (uuid_low ^ seq).wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    if z == 0 {
        z = 1;
    }
    format!("{z:016x}")
}

/// Returns `true` if `s` conforms to the schema metric-key regex `^[a-z0-9_.:-]+$`.
pub fn is_valid_metric_key(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b':' | b'-')
        })
}

/// Normalizes an identifier (e.g., `server_id`, `tool`) to conform to `^[a-z0-9_-]+$`.
pub fn sanitize_ident(s: &str) -> String {
    let out: String = s
        .chars()
        .map(|c| {
            let lc = c.to_ascii_lowercase();
            if lc.is_ascii_lowercase() || lc.is_ascii_digit() || matches!(lc, '_' | '-') {
                lc
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        "unknown".to_owned()
    } else {
        out
    }
}

/// Normalizes an artifact key to conform to `^[a-z0-9_.:-]+$`.
pub fn sanitize_key(s: &str) -> String {
    let out: String = s
        .chars()
        .map(|c| {
            let lc = c.to_ascii_lowercase();
            if lc.is_ascii_lowercase() || lc.is_ascii_digit() || matches!(lc, '_' | '.' | ':' | '-')
            {
                lc
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() {
        "unknown".to_owned()
    } else {
        out
    }
}

/// Reads `SILICORE_TELEMETRY_CAPTURE_CONTENT` (`false` by default per `RFC-004 §2.5`).
pub fn capture_content_enabled() -> bool {
    env::var("SILICORE_TELEMETRY_CAPTURE_CONTENT")
        .map(|v| v.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// Recursively removes sensitive content/secret keys from a telemetry payload object.
pub fn redact_payload(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|k, _| {
                let lc = k.to_ascii_lowercase();
                !SENSITIVE_KEYS.contains(&lc.as_str())
            });
            for v in map.values_mut() {
                redact_payload(v);
            }
        }
        Value::Array(items) => {
            for item in items {
                redact_payload(item);
            }
        }
        _ => {}
    }
}

/// Non-blocking kernel telemetry emitter backed by a bounded MPSC channel, a single
/// background Redis Streams writer task, and a broadcast channel for SSE fan-out (`RFC-004 §2.1–2.2`).
#[derive(Clone)]
pub struct TelemetryEmitter {
    tx: mpsc::Sender<TelemetryCommand>,
    broadcast_tx: broadcast::Sender<KernelTelemetryEvent>,
    metrics: Arc<KernelMetrics>,
    capture_content: bool,
    job_traces: Arc<DashMap<Uuid, JobTraceContext>>,
    task_spans: Arc<DashMap<(Uuid, String), String>>,
}

impl TelemetryEmitter {
    /// Creates a `TelemetryEmitter` and spawns its background Redis Streams writer loop
    /// when called within a Tokio runtime.
    pub fn spawn(redis: ConnectionManager, metrics: Arc<KernelMetrics>) -> Self {
        let (tx, rx) = mpsc::channel(TELEMETRY_CHANNEL_CAPACITY);
        let (broadcast_tx, _) = broadcast::channel(TELEMETRY_BROADCAST_CAPACITY);
        let emitter = Self {
            tx,
            broadcast_tx: broadcast_tx.clone(),
            metrics,
            capture_content: capture_content_enabled(),
            job_traces: Arc::new(DashMap::new()),
            task_spans: Arc::new(DashMap::new()),
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(run_writer_loop(redis, rx, broadcast_tx));
        }
        emitter
    }

    /// Creates an emitter with a caller-owned receiver for deterministic backpressure unit tests.
    pub fn with_capacity_for_test(capacity: usize) -> (Self, mpsc::Receiver<TelemetryCommand>) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let (broadcast_tx, _) = broadcast::channel(TELEMETRY_BROADCAST_CAPACITY);
        let emitter = Self {
            tx,
            broadcast_tx,
            metrics: Arc::new(KernelMetrics::new()),
            capture_content: false,
            job_traces: Arc::new(DashMap::new()),
            task_spans: Arc::new(DashMap::new()),
        };
        (emitter, rx)
    }

    /// Subscribes to finalized telemetry events broadcast immediately after Redis flush.
    pub fn subscribe(&self) -> broadcast::Receiver<KernelTelemetryEvent> {
        self.broadcast_tx.subscribe()
    }

    /// Enqueues a telemetry event without ever blocking the caller.
    ///
    /// Sensitive keys are stripped prior to enqueueing. If the bounded channel is full or closed,
    /// `metrics.telemetry_dropped_total` is incremented and the call returns immediately.
    pub fn emit(&self, mut draft: TelemetryDraft) {
        redact_payload(&mut draft.payload);
        if self.tx.try_send(TelemetryCommand::Event(draft)).is_err() {
            self.metrics.record_telemetry_dropped();
            warn!("telemetry channel full or closed; dropping event");
        }
    }

    pub fn dropped_total(&self) -> u64 {
        self.metrics.telemetry_dropped_total()
    }

    pub fn capture_content(&self) -> bool {
        self.capture_content
    }

    /// Waits until all events queued prior to this call have been flushed to Redis Streams.
    pub async fn flush(&self) {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.tx.send(TelemetryCommand::Flush(ack_tx)).await.is_ok() {
            let _ = ack_rx.await;
        }
    }

    /// Flushes remaining queued events and terminates the background writer task cleanly.
    pub async fn shutdown(&self) {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self
            .tx
            .send(TelemetryCommand::Shutdown(ack_tx))
            .await
            .is_ok()
        {
            let _ = ack_rx.await;
        }
    }

    pub fn register_job_trace(
        &self,
        job_id: Uuid,
        trace_id: String,
        root_span_id: String,
        started_at_ms: u64,
        node_count: usize,
    ) {
        self.job_traces.insert(
            job_id,
            JobTraceContext {
                trace_id,
                root_span_id,
                started_at_ms,
                node_count,
            },
        );
    }

    /// Returns `(trace_id, root_span_id, started_at_ms, node_count)` for `job_id`,
    /// falling back to deterministic valid W3C IDs if the cache entry is absent.
    pub fn job_trace(&self, job_id: Uuid) -> (String, String, u64, usize) {
        if let Some(ctx) = self.job_traces.get(&job_id) {
            return (
                ctx.trace_id.clone(),
                ctx.root_span_id.clone(),
                ctx.started_at_ms,
                ctx.node_count,
            );
        }
        let trace_id = job_id.as_simple().to_string();
        let root_span_id = format!(
            "{:016x}",
            (u128::from_be_bytes(*job_id.as_bytes()) as u64) | 1
        );
        (trace_id, root_span_id, now_ms(), 1)
    }

    pub fn clear_job_trace(&self, job_id: Uuid) {
        self.job_traces.remove(&job_id);
        self.task_spans.retain(|(jid, _), _| *jid != job_id);
    }

    pub fn begin_task_span(&self, job_id: Uuid, task_id: &str) -> String {
        let span_id = new_span_id();
        self.task_spans
            .insert((job_id, task_id.to_owned()), span_id.clone());
        span_id
    }

    pub fn current_task_span(&self, job_id: Uuid, task_id: &str) -> String {
        if let Some(span_id) = self.task_spans.get(&(job_id, task_id.to_owned())) {
            return span_id.clone();
        }
        let (_, root_span_id, _, _) = self.job_trace(job_id);
        root_span_id
    }

    pub fn clear_task_span(&self, job_id: Uuid, task_id: &str) {
        self.task_spans.remove(&(job_id, task_id.to_owned()));
    }
}

async fn run_writer_loop(
    mut redis: ConnectionManager,
    mut rx: mpsc::Receiver<TelemetryCommand>,
    broadcast_tx: broadcast::Sender<KernelTelemetryEvent>,
) {
    let mut batch: Vec<TelemetryDraft> = Vec::with_capacity(MAX_BATCH_SIZE);
    let mut flush_acks: Vec<oneshot::Sender<()>> = Vec::new();
    let mut shutdown_acks: Vec<oneshot::Sender<()>> = Vec::new();

    loop {
        let Some(first) = rx.recv().await else {
            break;
        };
        let mut should_shutdown = false;

        match first {
            TelemetryCommand::Event(draft) => batch.push(draft),
            TelemetryCommand::Flush(ack) => flush_acks.push(ack),
            TelemetryCommand::Shutdown(ack) => {
                shutdown_acks.push(ack);
                should_shutdown = true;
            }
        }

        while batch.len() < MAX_BATCH_SIZE {
            match rx.try_recv() {
                Ok(TelemetryCommand::Event(draft)) => batch.push(draft),
                Ok(TelemetryCommand::Flush(ack)) => flush_acks.push(ack),
                Ok(TelemetryCommand::Shutdown(ack)) => {
                    shutdown_acks.push(ack);
                    should_shutdown = true;
                }
                Err(_) => break,
            }
        }

        // If shutting down, drain any remaining queued events beyond MAX_BATCH_SIZE before exit.
        if should_shutdown {
            loop {
                if !batch.is_empty() {
                    flush_batch(&mut redis, &mut batch, &broadcast_tx).await;
                }
                let mut drained_any = false;
                while batch.len() < MAX_BATCH_SIZE {
                    match rx.try_recv() {
                        Ok(TelemetryCommand::Event(draft)) => {
                            batch.push(draft);
                            drained_any = true;
                        }
                        Ok(TelemetryCommand::Flush(ack)) => flush_acks.push(ack),
                        Ok(TelemetryCommand::Shutdown(ack)) => shutdown_acks.push(ack),
                        Err(_) => break,
                    }
                }
                if !drained_any && batch.is_empty() {
                    break;
                }
            }
        } else if !batch.is_empty() {
            flush_batch(&mut redis, &mut batch, &broadcast_tx).await;
        }

        for ack in flush_acks.drain(..) {
            let _ = ack.send(());
        }
        if should_shutdown {
            for ack in shutdown_acks.drain(..) {
                let _ = ack.send(());
            }
            break;
        }
    }
}

async fn flush_batch(
    redis: &mut ConnectionManager,
    batch: &mut Vec<TelemetryDraft>,
    broadcast_tx: &broadcast::Sender<KernelTelemetryEvent>,
) {
    let count = batch.len();
    if count == 0 {
        return;
    }

    let end_seq: i64 = match redis::cmd("INCRBY")
        .arg(TELEMETRY_SEQ_KEY)
        .arg(count as i64)
        .query_async(redis)
        .await
    {
        Ok(seq) => seq,
        Err(err) => {
            warn!(error = %err, dropped = count, "failed to allocate telemetry seq_id batch");
            batch.clear();
            return;
        }
    };

    let start_seq = (end_seq.max(count as i64) as u64) - (count as u64) + 1;
    let mut pipe = redis::pipe();
    let mut finalized = Vec::with_capacity(count);

    for (idx, draft) in batch.drain(..).enumerate() {
        let seq_id = start_seq + (idx as u64);
        let event = draft.into_event(seq_id);
        let event_json = match serde_json::to_string(&event) {
            Ok(json) => json,
            Err(err) => {
                warn!(error = %err, event_type = event.event_type.as_str(), "failed to serialize telemetry event");
                continue;
            }
        };

        let seq_str = event.seq_id.to_string();
        let id_str = event.event_id.to_string();
        let job_str = event.job_id.map(|j| j.to_string()).unwrap_or_default();

        pipe.cmd("XADD")
            .arg(TELEMETRY_GLOBAL_STREAM)
            .arg("MAXLEN")
            .arg("~")
            .arg(TELEMETRY_GLOBAL_MAXLEN)
            .arg("*")
            .arg("seq_id")
            .arg(&seq_str)
            .arg("event_id")
            .arg(&id_str)
            .arg("category")
            .arg(event.category.as_str())
            .arg("event_type")
            .arg(event.event_type.as_str())
            .arg("severity")
            .arg(event.severity.as_str())
            .arg("trace_id")
            .arg(&event.trace_id)
            .arg("job_id")
            .arg(&job_str)
            .arg("event")
            .arg(&event_json);

        if let Some(job_id) = event.job_id {
            let jstream = job_events(job_id);
            pipe.cmd("XADD")
                .arg(&jstream)
                .arg("*")
                .arg("seq_id")
                .arg(&seq_str)
                .arg("event_id")
                .arg(&id_str)
                .arg("category")
                .arg(event.category.as_str())
                .arg("event_type")
                .arg(event.event_type.as_str())
                .arg("severity")
                .arg(event.severity.as_str())
                .arg("trace_id")
                .arg(&event.trace_id)
                .arg("job_id")
                .arg(&job_str)
                .arg("event")
                .arg(&event_json);

            if matches!(
                event.event_type,
                EventType::JobCompleted | EventType::JobFailed | EventType::JobBudgetAborted
            ) {
                pipe.cmd("EXPIRE")
                    .arg(&jstream)
                    .arg(TELEMETRY_JOB_EVENTS_TTL_SECS);
            }
        }

        finalized.push(event);
    }

    if let Err(err) = pipe.query_async::<()>(redis).await {
        warn!(error = %err, "failed to flush telemetry batch to Redis Streams");
        return;
    }

    for event in finalized {
        let _ = broadcast_tx.send(event);
    }
}
