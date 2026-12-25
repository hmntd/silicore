use std::collections::BTreeMap;
use std::env;
use std::sync::Arc;

use dashmap::DashMap;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::json;
use silicore_mcp::{
    McpBus, McpBusConfig, McpConfigError, McpServerConfig, McpTelemetryEvent, McpTelemetrySink,
    McpToolDefinition, McpTransport, McpTransportClient, PeripheralEvent, PeripheralEventHook,
    PeripheralSnapshot, PeripheralState, RedisTokenBucketLimiter, SsePeripheralSupervisor,
    StdioPeripheralSupervisor, validate_bus_config,
};
use silicore_mem::{mcp_server_state, mcp_server_tools};
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};
use uuid::Uuid;

use crate::telemetry::{
    EventCategory, EventType, Severity, TelemetryDraft, TelemetryEmitter, new_span_id,
    new_trace_id, sanitize_ident,
};

/// HTTP summary returned by `GET /v1/mcp/servers` and `POST /v1/mcp/reload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerSummary {
    pub server_id: String,
    pub transport_type: String,
    pub status: PeripheralState,
    pub cached_tool_count: usize,
    pub last_probe_ms: u64,
    pub failure_count: u64,
    #[serde(default)]
    pub active_calls: usize,
}

struct ServerEntry {
    config: McpServerConfig,
    client: Arc<dyn McpTransportClient>,
    stdio_supervisor: Option<Arc<StdioPeripheralSupervisor>>,
}

struct McpRegistryInner {
    redis: ConnectionManager,
    bus: McpBus,
    reload_lock: Mutex<()>,
    config: RwLock<Option<McpBusConfig>>,
    servers: RwLock<BTreeMap<String, ServerEntry>>,
    telemetry: Arc<std::sync::RwLock<Option<TelemetryEmitter>>>,
    last_states: Arc<DashMap<String, PeripheralState>>,
}

/// Kernel-managed MCP peripheral registry, lifecycle supervisor, `McpBus`, and Redis cache.
#[derive(Clone)]
pub struct McpRegistry {
    inner: Arc<McpRegistryInner>,
}

impl McpRegistry {
    pub fn empty(redis: ConnectionManager) -> Self {
        let limiter = Arc::new(RedisTokenBucketLimiter::new(redis.clone()));
        let telemetry = Arc::new(std::sync::RwLock::new(None));
        let last_states = Arc::new(DashMap::new());
        let hook = build_redis_hook(
            redis.clone(),
            Arc::clone(&telemetry),
            Arc::clone(&last_states),
        );
        let bus = McpBus::new(limiter, Some(hook));
        Self {
            inner: Arc::new(McpRegistryInner {
                redis,
                bus,
                reload_lock: Mutex::new(()),
                config: RwLock::new(None),
                servers: RwLock::new(BTreeMap::new()),
                telemetry,
                last_states,
            }),
        }
    }

    /// Attaches a [`TelemetryEmitter`] so peripheral, circuit, call, and security events
    /// flow into the kernel Redis Streams telemetry pipeline.
    pub fn attach_telemetry(&self, telemetry: TelemetryEmitter) {
        if let Ok(mut guard) = self.inner.telemetry.write() {
            *guard = Some(telemetry.clone());
        }
        let sink = Arc::new(KernelMcpTelemetrySink {
            telemetry,
            last_states: Arc::clone(&self.inner.last_states),
        });
        self.inner.bus.set_telemetry_sink(sink);
    }

    /// Loads and starts peripherals configured by `SILICORE_MCP_CONFIG` (optional).
    pub async fn from_env(redis: ConnectionManager) -> Result<Self, String> {
        let registry = Self::empty(redis);
        let Ok(path) = env::var("SILICORE_MCP_CONFIG") else {
            return Ok(registry);
        };
        if path.trim().is_empty() {
            return Ok(registry);
        }

        let config = load_manifest_from_path(&path)?;
        registry
            .apply_config(config)
            .await
            .map_err(|e| format!("invalid MCP config in {path:?}: {e}"))?;
        info!(path = %path, "loaded SILICORE_MCP_CONFIG");
        Ok(registry)
    }

    /// Returns a handle to the live [`McpBus`] controller backing this registry.
    pub fn bus(&self) -> McpBus {
        self.inner.bus.clone()
    }

    /// Validates `config`, shuts down removed/changed peripherals, starts added/changed ones
    /// (`stdio` or `sse`), and preserves unchanged peripherals without interruption.
    pub async fn apply_config(
        &self,
        config: McpBusConfig,
    ) -> Result<Vec<McpServerSummary>, McpConfigError> {
        validate_bus_config(&config)?;

        let _guard = self.inner.reload_lock.lock().await;

        let desired: BTreeMap<String, McpServerConfig> = config
            .servers
            .iter()
            .cloned()
            .map(|s| (s.server_id.clone(), s))
            .collect();

        let (mut kept, to_stop) = {
            let mut existing = self.inner.servers.write().await;
            let mut kept = BTreeMap::new();
            let mut to_stop = Vec::new();
            let old_entries = std::mem::take(&mut *existing);
            for (server_id, entry) in old_entries {
                if desired.get(&server_id) == Some(&entry.config) {
                    kept.insert(server_id, entry);
                } else {
                    let removed_completely = !desired.contains_key(&server_id);
                    self.inner.bus.remove_server(&server_id);
                    to_stop.push((server_id, entry, removed_completely));
                }
            }
            (kept, to_stop)
        };

        // Shut down removed/changed supervisors BEFORE spawning replacements so stale STOPPED
        // state transitions cannot overwrite fresh Redis entries.
        for (server_id, entry, removed_completely) in to_stop {
            let _ = entry.client.shutdown().await;
            if removed_completely {
                self.inner.last_states.remove(&server_id);
                delete_server_redis_keys(&self.inner.redis, &server_id).await;
            }
        }

        // Start added/changed servers and register them on the live McpBus.
        for (server_id, server_cfg) in desired {
            if kept.contains_key(&server_id) {
                continue;
            }
            let hook = build_redis_hook(
                self.inner.redis.clone(),
                Arc::clone(&self.inner.telemetry),
                Arc::clone(&self.inner.last_states),
            );
            match &server_cfg.transport {
                McpTransport::Stdio { .. } => {
                    match StdioPeripheralSupervisor::spawn(server_cfg.clone(), Some(hook)) {
                        Ok(supervisor) => {
                            let supervisor = Arc::new(supervisor);
                            let client: Arc<dyn McpTransportClient> =
                                Arc::clone(&supervisor) as Arc<dyn McpTransportClient>;
                            self.inner
                                .bus
                                .register_server(server_cfg.clone(), Arc::clone(&client));
                            kept.insert(
                                server_id,
                                ServerEntry {
                                    config: server_cfg,
                                    client,
                                    stdio_supervisor: Some(supervisor),
                                },
                            );
                        }
                        Err(err) => {
                            warn!(server_id = %server_id, error = %err, "failed to start stdio supervisor");
                        }
                    }
                }
                McpTransport::Sse { .. } => {
                    match SsePeripheralSupervisor::spawn(server_cfg.clone(), Some(hook)) {
                        Ok(supervisor) => {
                            let client: Arc<dyn McpTransportClient> = Arc::new(supervisor);
                            self.inner
                                .bus
                                .register_server(server_cfg.clone(), Arc::clone(&client));
                            kept.insert(
                                server_id,
                                ServerEntry {
                                    config: server_cfg,
                                    client,
                                    stdio_supervisor: None,
                                },
                            );
                        }
                        Err(err) => {
                            warn!(server_id = %server_id, error = %err, "failed to start SSE supervisor");
                        }
                    }
                }
            }
        }

        *self.inner.servers.write().await = kept;
        self.inner.bus.set_bus_defaults(config.bus_defaults.clone());
        *self.inner.config.write().await = Some(config);

        Ok(self.list_servers().await)
    }

    pub async fn list_servers(&self) -> Vec<McpServerSummary> {
        self.inner
            .bus
            .list_server_statuses()
            .into_iter()
            .map(|s| McpServerSummary {
                server_id: s.server_id,
                transport_type: s.transport_type.to_owned(),
                status: s.status,
                cached_tool_count: s.cached_tool_count,
                last_probe_ms: s.last_probe_ms,
                failure_count: s.failure_count,
                active_calls: s.active_calls,
            })
            .collect()
    }

    pub async fn config_snapshot(&self) -> Option<McpBusConfig> {
        self.inner.config.read().await.clone()
    }

    pub async fn get_stdio_supervisor(
        &self,
        server_id: &str,
    ) -> Option<Arc<StdioPeripheralSupervisor>> {
        let guard = self.inner.servers.read().await;
        guard
            .get(server_id)
            .and_then(|e| e.stdio_supervisor.clone())
    }

    /// Gracefully drains and shuts down all active MCP peripheral supervisors.
    pub async fn shutdown_all(&self) {
        let _guard = self.inner.reload_lock.lock().await;
        let entries = {
            let mut guard = self.inner.servers.write().await;
            std::mem::take(&mut *guard)
        };
        for (server_id, entry) in entries {
            self.inner.bus.remove_server(&server_id);
            let _ = entry.client.shutdown().await;
        }
    }
}

pub fn load_manifest_from_path(path: &str) -> Result<McpBusConfig, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read MCP config file {path:?}: {e}"))?;
    let cfg: McpBusConfig = serde_json::from_str(&raw)
        .map_err(|e| format!("failed to parse MCP config JSON in {path:?}: {e}"))?;
    validate_bus_config(&cfg).map_err(|e| format!("invalid MCP config in {path:?}: {e}"))?;
    Ok(cfg)
}

struct KernelMcpTelemetrySink {
    telemetry: TelemetryEmitter,
    last_states: Arc<DashMap<String, PeripheralState>>,
}

impl McpTelemetrySink for KernelMcpTelemetrySink {
    fn emit(&self, event: McpTelemetryEvent) {
        match event {
            McpTelemetryEvent::CallStarted {
                server_id,
                tool,
                call_id,
                context,
            } => {
                let job_id = context
                    .job_id
                    .as_deref()
                    .and_then(|s| Uuid::parse_str(s).ok());
                let trace_id = context.trace_id.unwrap_or_else(new_trace_id);
                let span_id = context.span_id.unwrap_or_else(new_span_id);
                self.telemetry.emit(TelemetryDraft::new(
                    trace_id,
                    span_id,
                    context.parent_span_id,
                    job_id,
                    context.task_id,
                    None,
                    EventCategory::McpBus,
                    EventType::McpCallStarted,
                    Severity::Info,
                    json!({
                        "server_id": sanitize_ident(&server_id),
                        "tool": sanitize_ident(&tool),
                        "call_id": if call_id.is_empty() { "unknown" } else { call_id.as_str() },
                    }),
                ));
            }
            McpTelemetryEvent::CallCompleted {
                server_id,
                tool,
                call_id,
                latency_ms,
                wait_ms,
                status,
                context,
            } => {
                let job_id = context
                    .job_id
                    .as_deref()
                    .and_then(|s| Uuid::parse_str(s).ok());
                let trace_id = context.trace_id.unwrap_or_else(new_trace_id);
                let span_id = context.span_id.unwrap_or_else(new_span_id);
                let severity = match status {
                    "OK" => Severity::Info,
                    "TIMEOUT" => Severity::Error,
                    _ => Severity::Warn,
                };
                self.telemetry.emit(TelemetryDraft::new(
                    trace_id,
                    span_id,
                    context.parent_span_id,
                    job_id,
                    context.task_id,
                    None,
                    EventCategory::McpBus,
                    EventType::McpCallCompleted,
                    severity,
                    json!({
                        "server_id": sanitize_ident(&server_id),
                        "tool": sanitize_ident(&tool),
                        "call_id": if call_id.is_empty() { "unknown" } else { call_id.as_str() },
                        "latency_ms": latency_ms,
                        "wait_ms": wait_ms,
                        "status": status,
                        "spill_key": null,
                    }),
                ));
            }
            McpTelemetryEvent::RateLimited {
                server_id,
                tool,
                call_id,
                wait_ms,
                context,
            } => {
                let job_id = context
                    .job_id
                    .as_deref()
                    .and_then(|s| Uuid::parse_str(s).ok());
                let trace_id = context.trace_id.unwrap_or_else(new_trace_id);
                self.telemetry.emit(TelemetryDraft::new(
                    trace_id,
                    new_span_id(),
                    context.parent_span_id,
                    job_id,
                    context.task_id,
                    None,
                    EventCategory::McpBus,
                    EventType::McpRateLimited,
                    Severity::Warn,
                    json!({
                        "server_id": sanitize_ident(&server_id),
                        "tool": sanitize_ident(&tool),
                        "call_id": if call_id.is_empty() { "unknown" } else { call_id.as_str() },
                        "wait_ms": wait_ms,
                    }),
                ));
            }
            McpTelemetryEvent::CircuitTransition {
                server_id,
                from_state,
                to_state,
            } => {
                let prev = self.last_states.insert(server_id.clone(), to_state);
                if prev == Some(to_state) {
                    return;
                }
                let severity = match to_state {
                    PeripheralState::Degraded
                    | PeripheralState::CircuitOpen
                    | PeripheralState::Backoff
                    | PeripheralState::Disconnected => Severity::Warn,
                    _ => Severity::Info,
                };
                self.telemetry.emit(TelemetryDraft::new(
                    new_trace_id(),
                    new_span_id(),
                    None,
                    None,
                    None,
                    None,
                    EventCategory::McpBus,
                    EventType::McpCircuitTransition,
                    severity,
                    json!({
                        "server_id": sanitize_ident(&server_id),
                        "from_circuit_state": prev.unwrap_or(from_state).as_str(),
                        "circuit_state": to_state.as_str(),
                    }),
                ));
            }
            McpTelemetryEvent::PermissionDenied {
                server_id,
                tool,
                violation_code,
                context,
            } => {
                let job_id = context
                    .job_id
                    .as_deref()
                    .and_then(|s| Uuid::parse_str(s).ok());
                let trace_id = context.trace_id.unwrap_or_else(new_trace_id);
                self.telemetry.emit(TelemetryDraft::new(
                    trace_id,
                    new_span_id(),
                    context.parent_span_id,
                    job_id,
                    context.task_id,
                    None,
                    EventCategory::Security,
                    EventType::McpPermissionDenied,
                    Severity::Warn,
                    json!({
                        "server_id": sanitize_ident(&server_id),
                        "tool": sanitize_ident(&tool),
                        "violation_code": violation_code,
                    }),
                ));
            }
            McpTelemetryEvent::SchemaRejected {
                server_id,
                tool,
                violation_code,
                context,
            } => {
                let job_id = context
                    .job_id
                    .as_deref()
                    .and_then(|s| Uuid::parse_str(s).ok());
                let trace_id = context.trace_id.unwrap_or_else(new_trace_id);
                self.telemetry.emit(TelemetryDraft::new(
                    trace_id,
                    new_span_id(),
                    context.parent_span_id,
                    job_id,
                    context.task_id,
                    None,
                    EventCategory::Security,
                    EventType::McpSchemaRejected,
                    Severity::Warn,
                    json!({
                        "server_id": sanitize_ident(&server_id),
                        "tool": sanitize_ident(&tool),
                        "violation_code": violation_code,
                    }),
                ));
            }
        }
    }
}

fn build_redis_hook(
    redis: ConnectionManager,
    telemetry: Arc<std::sync::RwLock<Option<TelemetryEmitter>>>,
    last_states: Arc<DashMap<String, PeripheralState>>,
) -> PeripheralEventHook {
    Arc::new(move |event| {
        let redis = redis.clone();
        let telemetry = Arc::clone(&telemetry);
        let last_states = Arc::clone(&last_states);
        Box::pin(async move {
            let snapshot = match &event {
                PeripheralEvent::StateChanged(snapshot) => {
                    write_server_state(&redis, snapshot).await;
                    snapshot.clone()
                }
                PeripheralEvent::ToolsDiscovered { snapshot, tools } => {
                    write_server_tools_and_state(&redis, snapshot, tools).await;
                    snapshot.clone()
                }
            };

            let prev = last_states.insert(snapshot.server_id.clone(), snapshot.state);
            if prev != Some(snapshot.state)
                && let Ok(guard) = telemetry.read()
                && let Some(emitter) = guard.as_ref()
            {
                let severity = match snapshot.state {
                    PeripheralState::Degraded
                    | PeripheralState::CircuitOpen
                    | PeripheralState::Backoff
                    | PeripheralState::Disconnected => Severity::Warn,
                    _ => Severity::Info,
                };
                emitter.emit(TelemetryDraft::new(
                    new_trace_id(),
                    new_span_id(),
                    None,
                    None,
                    None,
                    None,
                    EventCategory::McpBus,
                    EventType::McpCircuitTransition,
                    severity,
                    json!({
                        "server_id": sanitize_ident(&snapshot.server_id),
                        "from_circuit_state": prev.unwrap_or(PeripheralState::Disconnected).as_str(),
                        "circuit_state": snapshot.state.as_str(),
                    }),
                ));
            }
        })
    })
}

async fn write_server_state(redis: &ConnectionManager, snapshot: &PeripheralSnapshot) {
    let mut conn = redis.clone();
    let state_key = mcp_server_state(&snapshot.server_id);
    let res: Result<(), redis::RedisError> = redis::pipe()
        .atomic()
        .hset_multiple(
            &state_key,
            &[
                ("status", snapshot.state.as_str().to_owned()),
                ("transport", snapshot.transport_type.to_owned()),
                ("last_probe_ms", snapshot.last_probe_ms.to_string()),
                ("failure_count", snapshot.failure_count.to_string()),
            ],
        )
        .query_async(&mut conn)
        .await;
    if let Err(err) = res {
        warn!(server_id = %snapshot.server_id, error = %err, "failed to update MCP server state in Redis");
    }
}

async fn write_server_tools_and_state(
    redis: &ConnectionManager,
    snapshot: &PeripheralSnapshot,
    tools: &[McpToolDefinition],
) {
    let mut conn = redis.clone();
    let state_key = mcp_server_state(&snapshot.server_id);
    let tools_key = mcp_server_tools(&snapshot.server_id);

    let mut pipe = redis::pipe();
    pipe.atomic().del(&tools_key);
    for tool in tools {
        if let Ok(json) = serde_json::to_string(tool) {
            pipe.hset(&tools_key, &tool.name, json);
        }
    }
    pipe.hset_multiple(
        &state_key,
        &[
            ("status", snapshot.state.as_str().to_owned()),
            ("transport", snapshot.transport_type.to_owned()),
            ("last_probe_ms", snapshot.last_probe_ms.to_string()),
            ("failure_count", snapshot.failure_count.to_string()),
        ],
    );

    if let Err(err) = pipe.query_async::<()>(&mut conn).await {
        warn!(server_id = %snapshot.server_id, error = %err, "failed to cache MCP tools in Redis");
    }
}

async fn delete_server_redis_keys(redis: &ConnectionManager, server_id: &str) {
    let mut conn = redis.clone();
    let res: Result<(), redis::RedisError> = redis::pipe()
        .atomic()
        .del(mcp_server_state(server_id))
        .del(mcp_server_tools(server_id))
        .query_async(&mut conn)
        .await;
    if let Err(err) = res {
        warn!(server_id = %server_id, error = %err, "failed to remove MCP Redis keys");
    }
}
