use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dashmap::DashMap;
use redis::aio::ConnectionManager;
use serde_json::Value;
use tokio::sync::Semaphore;
use tracing::warn;

use crate::circuit::{CircuitError, SlidingWindowCircuitBreaker};
use crate::client::{
    McpTransportClient, McpTransportError, PeripheralEvent, PeripheralEventHook, PeripheralSnapshot,
};
use crate::config::{BusDefaults, McpServerConfig, PeripheralState, TOKEN_BUCKET_LUA};
use crate::permissions::is_tool_permitted;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitDecision {
    Permitted,
    Throttled { wait_ms: u64 },
}

/// Pluggable distributed rate limiter backing Tier 3 (`TOKEN_BUCKET_LUA`).
#[async_trait]
pub trait RateLimiter: Send + Sync {
    async fn check_and_consume(
        &self,
        server_id: &str,
        now_ms: u64,
        rate_per_sec: f64,
        burst: f64,
        cost: f64,
    ) -> Result<RateLimitDecision, String>;
}

/// Production Tier 3 rate limiter executing `TOKEN_BUCKET_LUA` in Redis (`RFC-003 §3.2`).
#[derive(Clone)]
pub struct RedisTokenBucketLimiter {
    redis: ConnectionManager,
}

impl RedisTokenBucketLimiter {
    pub fn new(redis: ConnectionManager) -> Self {
        Self { redis }
    }
}

#[async_trait]
impl RateLimiter for RedisTokenBucketLimiter {
    async fn check_and_consume(
        &self,
        server_id: &str,
        now_ms: u64,
        rate_per_sec: f64,
        burst: f64,
        cost: f64,
    ) -> Result<RateLimitDecision, String> {
        let mut conn = self.redis.clone();
        let key = format!("silicore:mcp:ratelimit:{server_id}");
        let script = redis::Script::new(TOKEN_BUCKET_LUA);
        let result: Vec<i64> = script
            .key(key)
            .arg(now_ms)
            .arg(rate_per_sec)
            .arg(burst)
            .arg(cost)
            .invoke_async(&mut conn)
            .await
            .map_err(|e| format!("redis token bucket error: {e}"))?;

        if result.len() != 2 {
            return Err(format!("unexpected TOKEN_BUCKET_LUA result: {result:?}"));
        }

        if result[0] == 1 {
            Ok(RateLimitDecision::Permitted)
        } else {
            let wait_ms = u64::try_from(result[1].max(1)).unwrap_or(1);
            Ok(RateLimitDecision::Throttled { wait_ms })
        }
    }
}

/// Permissive in-memory limiter for unit tests without Redis.
#[derive(Debug, Default)]
pub struct NoopRateLimiter;

#[async_trait]
impl RateLimiter for NoopRateLimiter {
    async fn check_and_consume(
        &self,
        _server_id: &str,
        _now_ms: u64,
        _rate_per_sec: f64,
        _burst: f64,
        _cost: f64,
    ) -> Result<RateLimitDecision, String> {
        Ok(RateLimitDecision::Permitted)
    }
}

/// Input passed to [`McpBus::execute_tool_call`].
#[derive(Debug, Clone)]
pub struct ToolCallRequest {
    pub server: String,
    pub tool: String,
    pub arguments: Value,
    pub mcp_permissions: Vec<String>,
    pub remaining_task_timeout: Option<Duration>,
    pub traceparent: Option<String>,
}

/// Structured outcome returned by [`McpBus::execute_tool_call`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusCallOutcome {
    Ok {
        content: Value,
        latency_ms: u64,
        rate_limit_wait_ms: u64,
    },
    ToolApplicationError {
        error_code: String,
        message: String,
        latency_ms: u64,
    },
    PermissionDenied {
        server: String,
        tool: String,
        error_code: &'static str,
    },
    InfrastructureFault {
        error_code: &'static str,
        message: String,
    },
}

/// Live server status combining transport lifecycle, circuit breaker state, and semaphore usage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusServerStatus {
    pub server_id: String,
    pub transport_type: &'static str,
    pub status: PeripheralState,
    pub cached_tool_count: usize,
    pub last_probe_ms: u64,
    pub failure_count: u64,
    pub active_calls: usize,
}

/// Validates tool call `arguments` against a tool's JSON Schema, returning exact JSON pointers.
pub fn validate_tool_arguments(schema: &Value, arguments: &Value) -> Result<(), Vec<String>> {
    let validator = jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(schema)
        .map_err(|e| vec![format!("/: failed to compile inputSchema: {e}")])?;
    validate_with_compiled(&validator, arguments)
}

fn validate_with_compiled(
    validator: &jsonschema::Validator,
    arguments: &Value,
) -> Result<(), Vec<String>> {
    let errors: Vec<String> = validator
        .iter_errors(arguments)
        .map(|err| {
            let ptr = err.instance_path.as_str();
            let pointer = if ptr.is_empty() { "/" } else { ptr };
            format!("{pointer}: {err}")
        })
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

struct CachedValidator {
    schema: Value,
    validator: Arc<jsonschema::Validator>,
}

struct BusServerEntry {
    config: McpServerConfig,
    client: Arc<dyn McpTransportClient>,
    circuit: Arc<SlidingWindowCircuitBreaker>,
    semaphore: Arc<Semaphore>,
    compiled_schemas: Arc<DashMap<String, CachedValidator>>,
}

impl BusServerEntry {
    fn status(&self) -> BusServerStatus {
        let max_calls = usize::from(self.config.limits.max_concurrent_calls);
        let active_calls = max_calls.saturating_sub(self.semaphore.available_permits());
        let transport_state = self.client.state();
        BusServerStatus {
            server_id: self.config.server_id.clone(),
            transport_type: self.client.transport_type(),
            status: self.circuit.effective_peripheral_state(transport_state),
            cached_tool_count: self.client.cached_tools().len(),
            last_probe_ms: self.client.last_probe_ms().unwrap_or(0),
            failure_count: self.client.failure_count(),
            active_calls,
        }
    }

    fn snapshot(&self) -> PeripheralSnapshot {
        let status = self.status();
        PeripheralSnapshot {
            server_id: status.server_id,
            transport_type: status.transport_type,
            state: status.status,
            failure_count: status.failure_count,
            last_probe_ms: status.last_probe_ms,
            cached_tool_count: status.cached_tool_count,
        }
    }
}

/// Optional trace/job correlation context attached to an MCP tool call for kernel telemetry.
#[derive(Debug, Clone, Default)]
pub struct McpCallContext {
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub parent_span_id: Option<String>,
    pub job_id: Option<String>,
    pub task_id: Option<String>,
    pub call_id: Option<String>,
}

/// Zero-kernel-dependency telemetry events emitted by [`McpBus`].
#[derive(Debug, Clone)]
pub enum McpTelemetryEvent {
    CallStarted {
        server_id: String,
        tool: String,
        call_id: String,
        context: McpCallContext,
    },
    CallCompleted {
        server_id: String,
        tool: String,
        call_id: String,
        latency_ms: u64,
        wait_ms: u64,
        status: &'static str,
        context: McpCallContext,
    },
    RateLimited {
        server_id: String,
        tool: String,
        call_id: String,
        wait_ms: u64,
        context: McpCallContext,
    },
    CircuitTransition {
        server_id: String,
        from_state: PeripheralState,
        to_state: PeripheralState,
    },
    PermissionDenied {
        server_id: String,
        tool: String,
        violation_code: &'static str,
        context: McpCallContext,
    },
    SchemaRejected {
        server_id: String,
        tool: String,
        violation_code: &'static str,
        context: McpCallContext,
    },
}

/// Bridge sink implemented by `silicore-kernel` to forward [`McpTelemetryEvent`] records
/// into the non-blocking kernel `TelemetryEmitter` without introducing a crate cycle.
pub trait McpTelemetrySink: Send + Sync {
    fn emit(&self, event: McpTelemetryEvent);
}

struct McpBusInner {
    servers: DashMap<String, Arc<BusServerEntry>>,
    bus_defaults: std::sync::RwLock<BusDefaults>,
    rate_limiter: Arc<dyn RateLimiter>,
    state_sync: Option<PeripheralEventHook>,
    telemetry_sink: std::sync::RwLock<Option<Arc<dyn McpTelemetrySink>>>,
}

/// Zero-trust MCP execution controller enforcing permissions, schema checks, and 3-tier limits.
#[derive(Clone)]
pub struct McpBus {
    inner: Arc<McpBusInner>,
}

impl McpBus {
    pub fn new(
        rate_limiter: Arc<dyn RateLimiter>,
        state_sync: Option<PeripheralEventHook>,
    ) -> Self {
        Self {
            inner: Arc::new(McpBusInner {
                servers: DashMap::new(),
                bus_defaults: std::sync::RwLock::new(BusDefaults::default()),
                rate_limiter,
                state_sync,
                telemetry_sink: std::sync::RwLock::new(None),
            }),
        }
    }

    /// Attaches a telemetry sink receiving MCP call, rate-limit, circuit, and security events.
    pub fn set_telemetry_sink(&self, sink: Arc<dyn McpTelemetrySink>) {
        if let Ok(mut guard) = self.inner.telemetry_sink.write() {
            *guard = Some(sink);
        }
    }

    fn emit_telemetry(&self, event: McpTelemetryEvent) {
        if let Ok(guard) = self.inner.telemetry_sink.read()
            && let Some(sink) = guard.as_ref()
        {
            sink.emit(event);
        }
    }

    pub fn set_bus_defaults(&self, defaults: BusDefaults) {
        if let Ok(mut guard) = self.inner.bus_defaults.write() {
            *guard = defaults;
        }
    }

    pub fn bus_defaults(&self) -> BusDefaults {
        self.inner
            .bus_defaults
            .read()
            .map(|d| d.clone())
            .unwrap_or_default()
    }

    pub fn requires_explicit_grant(&self, server_id: &str, tool: &str) -> bool {
        self.inner
            .servers
            .get(server_id)
            .and_then(|entry| {
                entry
                    .config
                    .tool_policies
                    .get(tool)
                    .map(|p| p.requires_explicit_grant)
            })
            .unwrap_or(false)
    }

    pub fn max_response_bytes(&self, server_id: &str) -> usize {
        self.inner
            .servers
            .get(server_id)
            .map(|entry| entry.config.limits.max_response_bytes)
            .unwrap_or(16_384)
    }

    pub fn register_server(&self, config: McpServerConfig, client: Arc<dyn McpTransportClient>) {
        let max_calls = usize::from(config.limits.max_concurrent_calls);
        let server_id = config.server_id.clone();
        let entry = Arc::new(BusServerEntry {
            circuit: Arc::new(SlidingWindowCircuitBreaker::new(
                config.circuit_breaker.clone(),
            )),
            semaphore: Arc::new(Semaphore::new(max_calls)),
            compiled_schemas: Arc::new(DashMap::new()),
            config,
            client,
        });
        self.inner.servers.insert(server_id, entry);
    }

    pub fn remove_server(&self, server_id: &str) -> Option<Arc<dyn McpTransportClient>> {
        self.inner
            .servers
            .remove(server_id)
            .map(|(_, entry)| Arc::clone(&entry.client))
    }

    pub fn list_server_statuses(&self) -> Vec<BusServerStatus> {
        let mut statuses: Vec<BusServerStatus> = self
            .inner
            .servers
            .iter()
            .map(|entry| entry.value().status())
            .collect();
        statuses.sort_by(|a, b| a.server_id.cmp(&b.server_id));
        statuses
    }

    async fn sync_state(&self, entry: &BusServerEntry) {
        if let Some(hook) = &self.inner.state_sync {
            hook(PeripheralEvent::StateChanged(entry.snapshot())).await;
        }
    }

    /// Executes an MCP tool call through all security and backpressure gates (`RFC-003 §3–4`).
    pub async fn execute_tool_call(&self, req: ToolCallRequest) -> BusCallOutcome {
        self.execute_tool_call_with_context(req, None).await
    }

    /// Executes an MCP tool call with optional trace/job correlation context forwarded to any
    /// attached [`McpTelemetrySink`].
    pub async fn execute_tool_call_with_context(
        &self,
        req: ToolCallRequest,
        context: Option<McpCallContext>,
    ) -> BusCallOutcome {
        let ctx = context.unwrap_or_default();
        let call_id = ctx.call_id.clone().unwrap_or_else(|| "direct".to_owned());

        // Gate 1: Server lookup & default-deny allowlist check.
        let Some(entry) = self
            .inner
            .servers
            .get(&req.server)
            .map(|e| Arc::clone(e.value()))
        else {
            return BusCallOutcome::InfrastructureFault {
                error_code: "ERR_MCP_SERVER_NOT_FOUND",
                message: format!("MCP server {:?} is not registered", req.server),
            };
        };

        let requires_explicit_grant = entry
            .config
            .tool_policies
            .get(&req.tool)
            .map(|p| p.requires_explicit_grant)
            .unwrap_or(false);

        if !is_tool_permitted(
            &req.mcp_permissions,
            &req.server,
            &req.tool,
            requires_explicit_grant,
        ) {
            warn!(
                server_id = %req.server,
                tool = %req.tool,
                requires_explicit_grant,
                "ERR_MCP_PERMISSION_DENIED: unauthorized MCP tool invocation blocked"
            );
            self.emit_telemetry(McpTelemetryEvent::PermissionDenied {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                violation_code: "ERR_MCP_PERMISSION_DENIED",
                context: ctx,
            });
            return BusCallOutcome::PermissionDenied {
                server: req.server,
                tool: req.tool,
                error_code: "ERR_MCP_PERMISSION_DENIED",
            };
        }

        // Gate 2: Pre-dispatch JSON Schema argument validation against cached tools/list.
        let cached_tools = entry.client.cached_tools();
        let Some(tool_def) = cached_tools.iter().find(|t| t.name == req.tool) else {
            self.emit_telemetry(McpTelemetryEvent::SchemaRejected {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                violation_code: "ERR_MCP_SCHEMA_INVALID",
                context: ctx.clone(),
            });
            self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                call_id,
                latency_ms: 0,
                wait_ms: 0,
                status: "ERROR",
                context: ctx,
            });
            return BusCallOutcome::ToolApplicationError {
                error_code: "ERR_MCP_SCHEMA_INVALID".to_owned(),
                message: format!(
                    "/: tool {:?} is not declared in cached tools/list for server {:?}",
                    req.tool, req.server
                ),
                latency_ms: 0,
            };
        };

        let validator = match entry.compiled_schemas.get(&req.tool) {
            Some(cached) if cached.schema == tool_def.input_schema => Arc::clone(&cached.validator),
            _ => match jsonschema::draft202012::options()
                .should_validate_formats(true)
                .build(&tool_def.input_schema)
            {
                Ok(compiled) => {
                    let compiled = Arc::new(compiled);
                    entry.compiled_schemas.insert(
                        req.tool.clone(),
                        CachedValidator {
                            schema: tool_def.input_schema.clone(),
                            validator: Arc::clone(&compiled),
                        },
                    );
                    compiled
                }
                Err(err) => {
                    self.emit_telemetry(McpTelemetryEvent::SchemaRejected {
                        server_id: req.server.clone(),
                        tool: req.tool.clone(),
                        violation_code: "ERR_MCP_SCHEMA_INVALID",
                        context: ctx.clone(),
                    });
                    self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                        server_id: req.server.clone(),
                        tool: req.tool.clone(),
                        call_id,
                        latency_ms: 0,
                        wait_ms: 0,
                        status: "ERROR",
                        context: ctx,
                    });
                    return BusCallOutcome::ToolApplicationError {
                        error_code: "ERR_MCP_SCHEMA_INVALID".to_owned(),
                        message: format!("/: failed to compile inputSchema: {err}"),
                        latency_ms: 0,
                    };
                }
            },
        };

        if let Err(violations) = validate_with_compiled(&validator, &req.arguments) {
            self.emit_telemetry(McpTelemetryEvent::SchemaRejected {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                violation_code: "ERR_MCP_SCHEMA_INVALID",
                context: ctx.clone(),
            });
            self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                call_id,
                latency_ms: 0,
                wait_ms: 0,
                status: "ERROR",
                context: ctx,
            });
            return BusCallOutcome::ToolApplicationError {
                error_code: "ERR_MCP_SCHEMA_INVALID".to_owned(),
                message: violations.join("; "),
                latency_ms: 0,
            };
        }

        // Gate 3: Compute effective timeout budget.
        let configured_ms = entry
            .config
            .tool_policies
            .get(&req.tool)
            .and_then(|p| p.timeout_ms)
            .unwrap_or(entry.config.limits.default_timeout_ms);
        let mut effective_timeout = Duration::from_millis(configured_ms);
        if let Some(remaining_task) = req.remaining_task_timeout {
            effective_timeout = effective_timeout.min(remaining_task);
        }
        let deadline = Instant::now() + effective_timeout;

        self.emit_telemetry(McpTelemetryEvent::CallStarted {
            server_id: req.server.clone(),
            tool: req.tool.clone(),
            call_id: call_id.clone(),
            context: ctx.clone(),
        });

        // Gate 4 (Tier 1): Sliding-window circuit breaker.
        let state_before = entry
            .circuit
            .effective_peripheral_state(entry.client.state());
        let circuit_permit = match entry
            .circuit
            .acquire_permit(deadline.saturating_duration_since(Instant::now()))
            .await
        {
            Ok(permit) => permit,
            Err(CircuitError::CircuitOpen) => {
                let state_after = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                if state_after != state_before {
                    self.emit_telemetry(McpTelemetryEvent::CircuitTransition {
                        server_id: req.server.clone(),
                        from_state: state_before,
                        to_state: state_after,
                    });
                    self.sync_state(&entry).await;
                }
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: 0,
                    wait_ms: 0,
                    status: "ERROR",
                    context: ctx,
                });
                return BusCallOutcome::InfrastructureFault {
                    error_code: "ERR_MCP_CIRCUIT_OPEN",
                    message: format!("circuit breaker is open for server {:?}", req.server),
                };
            }
            Err(CircuitError::WaitTimeout) => {
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: 0,
                    wait_ms: 0,
                    status: "TIMEOUT",
                    context: ctx,
                });
                return BusCallOutcome::InfrastructureFault {
                    error_code: "ERR_MCP_TIMEOUT",
                    message: "timed out waiting for HALF_OPEN circuit probe".to_owned(),
                };
            }
        };

        if circuit_permit.is_probe() {
            let state_after = entry
                .circuit
                .effective_peripheral_state(entry.client.state());
            if state_after != state_before {
                self.emit_telemetry(McpTelemetryEvent::CircuitTransition {
                    server_id: req.server.clone(),
                    from_state: state_before,
                    to_state: state_after,
                });
            }
            self.sync_state(&entry).await;
        }

        // Gate 5 (Tier 2): Per-server concurrency semaphore.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                call_id,
                latency_ms: 0,
                wait_ms: 0,
                status: "TIMEOUT",
                context: ctx,
            });
            return BusCallOutcome::InfrastructureFault {
                error_code: "ERR_MCP_TIMEOUT",
                message: "timeout elapsed before acquiring concurrency slot".to_owned(),
            };
        }
        let _sem_permit =
            match tokio::time::timeout(remaining, Arc::clone(&entry.semaphore).acquire_owned())
                .await
            {
                Ok(Ok(permit)) => permit,
                Ok(Err(_)) => {
                    self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                        server_id: req.server.clone(),
                        tool: req.tool.clone(),
                        call_id,
                        latency_ms: 0,
                        wait_ms: 0,
                        status: "ERROR",
                        context: ctx,
                    });
                    return BusCallOutcome::InfrastructureFault {
                        error_code: "ERR_MCP_TRANSPORT_BROKEN",
                        message: "concurrency semaphore closed".to_owned(),
                    };
                }
                Err(_) => {
                    self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                        server_id: req.server.clone(),
                        tool: req.tool.clone(),
                        call_id,
                        latency_ms: 0,
                        wait_ms: 0,
                        status: "TIMEOUT",
                        context: ctx,
                    });
                    return BusCallOutcome::InfrastructureFault {
                        error_code: "ERR_MCP_TIMEOUT",
                        message: "timed out waiting for MCP concurrency semaphore".to_owned(),
                    };
                }
            };

        // Gate 6 (Tier 3): Distributed Redis Lua token bucket.
        let mut rate_limit_wait_ms = 0u64;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: 0,
                    wait_ms: rate_limit_wait_ms,
                    status: "TIMEOUT",
                    context: ctx,
                });
                return BusCallOutcome::InfrastructureFault {
                    error_code: "ERR_MCP_TIMEOUT",
                    message: "timed out waiting for MCP token bucket".to_owned(),
                };
            }

            let decision = self
                .inner
                .rate_limiter
                .check_and_consume(
                    &req.server,
                    now_ms(),
                    entry.config.limits.requests_per_second,
                    entry.config.limits.burst,
                    1.0,
                )
                .await;

            match decision {
                Ok(RateLimitDecision::Permitted) => break,
                Ok(RateLimitDecision::Throttled { wait_ms }) => {
                    let wait = Duration::from_millis(wait_ms);
                    if wait >= remaining {
                        self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                            server_id: req.server.clone(),
                            tool: req.tool.clone(),
                            call_id,
                            latency_ms: 0,
                            wait_ms: rate_limit_wait_ms,
                            status: "TIMEOUT",
                            context: ctx,
                        });
                        return BusCallOutcome::InfrastructureFault {
                            error_code: "ERR_MCP_TIMEOUT",
                            message: format!(
                                "rate limit wait ({wait_ms}ms) exceeds remaining timeout"
                            ),
                        };
                    }
                    self.emit_telemetry(McpTelemetryEvent::RateLimited {
                        server_id: req.server.clone(),
                        tool: req.tool.clone(),
                        call_id: call_id.clone(),
                        wait_ms,
                        context: ctx.clone(),
                    });
                    tokio::time::sleep(wait).await;
                    rate_limit_wait_ms = rate_limit_wait_ms.saturating_add(wait_ms);
                }
                Err(err) => {
                    self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                        server_id: req.server.clone(),
                        tool: req.tool.clone(),
                        call_id,
                        latency_ms: 0,
                        wait_ms: rate_limit_wait_ms,
                        status: "ERROR",
                        context: ctx,
                    });
                    return BusCallOutcome::InfrastructureFault {
                        error_code: "ERR_MCP_TRANSPORT_BROKEN",
                        message: err,
                    };
                }
            }
        }

        // Gate 7: Transport invocation & circuit state reconciliation.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                server_id: req.server.clone(),
                tool: req.tool.clone(),
                call_id,
                latency_ms: 0,
                wait_ms: rate_limit_wait_ms,
                status: "TIMEOUT",
                context: ctx,
            });
            return BusCallOutcome::InfrastructureFault {
                error_code: "ERR_MCP_TIMEOUT",
                message: "timeout elapsed before invoking MCP transport".to_owned(),
            };
        }

        let call_res = entry
            .client
            .call_tool_with_traceparent(
                &req.tool,
                req.arguments,
                remaining,
                req.traceparent.as_deref(),
            )
            .await;

        match call_res {
            Ok(output) => {
                let prev = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                circuit_permit.record_success();
                let next = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                if next != prev {
                    self.emit_telemetry(McpTelemetryEvent::CircuitTransition {
                        server_id: req.server.clone(),
                        from_state: prev,
                        to_state: next,
                    });
                    self.sync_state(&entry).await;
                }

                let status = if output.is_error { "ERROR" } else { "OK" };
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: output.latency_ms,
                    wait_ms: rate_limit_wait_ms,
                    status,
                    context: ctx,
                });

                if output.is_error {
                    BusCallOutcome::ToolApplicationError {
                        error_code: "ERR_MCP_TOOL_ERROR".to_owned(),
                        message: render_tool_error(&output.content),
                        latency_ms: output.latency_ms,
                    }
                } else {
                    BusCallOutcome::Ok {
                        content: output.content,
                        latency_ms: output.latency_ms,
                        rate_limit_wait_ms,
                    }
                }
            }
            Err(McpTransportError::ProtocolError(msg)) => {
                // Application/protocol-level RPC error does not trip the circuit breaker.
                let prev = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                circuit_permit.record_success();
                let next = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                if next != prev {
                    self.emit_telemetry(McpTelemetryEvent::CircuitTransition {
                        server_id: req.server.clone(),
                        from_state: prev,
                        to_state: next,
                    });
                    self.sync_state(&entry).await;
                }
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: 0,
                    wait_ms: rate_limit_wait_ms,
                    status: "ERROR",
                    context: ctx,
                });
                BusCallOutcome::ToolApplicationError {
                    error_code: "ERR_MCP_TOOL_ERROR".to_owned(),
                    message: msg,
                    latency_ms: 0,
                }
            }
            Err(McpTransportError::Timeout) => {
                let prev = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                circuit_permit.record_transport_failure(Instant::now());
                let next = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                if next != prev {
                    self.emit_telemetry(McpTelemetryEvent::CircuitTransition {
                        server_id: req.server.clone(),
                        from_state: prev,
                        to_state: next,
                    });
                    self.sync_state(&entry).await;
                }
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: 0,
                    wait_ms: rate_limit_wait_ms,
                    status: "TIMEOUT",
                    context: ctx,
                });
                BusCallOutcome::InfrastructureFault {
                    error_code: "ERR_MCP_TIMEOUT",
                    message: format!("MCP tool call {:?}:{} timed out", req.server, req.tool),
                }
            }
            Err(other) => {
                let prev = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                circuit_permit.record_transport_failure(Instant::now());
                let next = entry
                    .circuit
                    .effective_peripheral_state(entry.client.state());
                if next != prev {
                    self.emit_telemetry(McpTelemetryEvent::CircuitTransition {
                        server_id: req.server.clone(),
                        from_state: prev,
                        to_state: next,
                    });
                    self.sync_state(&entry).await;
                }
                self.emit_telemetry(McpTelemetryEvent::CallCompleted {
                    server_id: req.server.clone(),
                    tool: req.tool.clone(),
                    call_id,
                    latency_ms: 0,
                    wait_ms: rate_limit_wait_ms,
                    status: "ERROR",
                    context: ctx,
                });
                BusCallOutcome::InfrastructureFault {
                    error_code: "ERR_MCP_TRANSPORT_BROKEN",
                    message: other.to_string(),
                }
            }
        }
    }
}

fn render_tool_error(content: &Value) -> String {
    if let Some(arr) = content.as_array()
        && let Some(text) = arr
            .first()
            .and_then(|item| item.get("text"))
            .and_then(Value::as_str)
    {
        return text.to_owned();
    }
    if let Some(s) = content.as_str() {
        return s.to_owned();
    }
    content.to_string()
}
