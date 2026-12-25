use std::collections::BTreeMap;
use std::convert::Infallible;
use std::env;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::Json;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use dashmap::DashMap;
use futures_util::stream;
use serde::Deserialize;
use serde_json::{Value, json};
use silicore_kernel::build_router;
use silicore_kernel::mcp::{McpRegistry, McpServerSummary};
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig};
use silicore_mcp::{
    BusCallOutcome, BusDefaults, CircuitBreakerConfig, McpBus, McpBusConfig, McpCallOutput,
    McpServerConfig, McpToolDefinition, McpTransport, McpTransportClient, NoopRateLimiter,
    PeripheralLimits, PeripheralState, RedisTokenBucketLimiter, ToolCallRequest, ToolPolicy,
};
use silicore_mem::{mcp_rate_limit, mcp_server_state, mcp_server_tools};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, MutexGuard, mpsc, watch};
use uuid::Uuid;

fn test_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn env_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

struct MockSseState {
    expected_auth: Option<String>,
    sessions: DashMap<String, mpsc::UnboundedSender<String>>,
    ping_interval_ms: u64,
    silence_enabled: AtomicBool,
    tool_delay_ms: AtomicU64,
    fail_next_calls: AtomicUsize,
    call_count: AtomicUsize,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    inline_response: bool,
    destructive_calls: AtomicUsize,
}

impl MockSseState {
    fn new(expected_auth: Option<String>, ping_interval_ms: u64, inline_response: bool) -> Self {
        Self {
            expected_auth,
            sessions: DashMap::new(),
            ping_interval_ms,
            silence_enabled: AtomicBool::new(false),
            tool_delay_ms: AtomicU64::new(0),
            fail_next_calls: AtomicUsize::new(0),
            call_count: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            inline_response,
            destructive_calls: AtomicUsize::new(0),
        }
    }

    fn tools_list_json() -> Value {
        json!({
            "tools": [
                {
                    "name": "echo",
                    "description": "Echoes text back.",
                    "inputSchema": {
                        "type": "object",
                        "required": ["text"],
                        "properties": {
                            "text": { "type": "string" }
                        },
                        "additionalProperties": false
                    }
                },
                {
                    "name": "destructive_wipe",
                    "description": "Requires explicit grant.",
                    "inputSchema": {
                        "type": "object",
                        "required": ["target"],
                        "properties": {
                            "target": { "type": "string" }
                        },
                        "additionalProperties": false
                    }
                }
            ]
        })
    }

    async fn handle_rpc(&self, msg: &Value) -> Option<Value> {
        let id = msg.get("id")?.clone();
        if id.is_null() {
            return None;
        }
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        match method {
            "initialize" => Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-11-25",
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "mock-sse-mcp", "version": "0.3.0" }
                }
            })),
            "tools/list" => Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": Self::tools_list_json(),
            })),
            "tools/call" => {
                self.call_count.fetch_add(1, Ordering::AcqRel);
                let params = msg.get("params").cloned().unwrap_or(Value::Null);
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(json!({}));

                if name == "destructive_wipe" {
                    self.destructive_calls.fetch_add(1, Ordering::AcqRel);
                }

                let cur = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak_in_flight.fetch_max(cur, Ordering::AcqRel);

                let delay_ms = self.tool_delay_ms.load(Ordering::Acquire);
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }

                self.in_flight.fetch_sub(1, Ordering::AcqRel);

                let text = match name {
                    "echo" => args.get("text").and_then(Value::as_str).unwrap_or(""),
                    "destructive_wipe" => "wiped",
                    _ => "unknown",
                };
                Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": text }],
                        "isError": false
                    }
                }))
            }
            _ => Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": "method not found" }
            })),
        }
    }
}

#[derive(Deserialize)]
struct SessionQuery {
    session_id: String,
}

async fn mock_sse_handler(
    State(state): State<Arc<MockSseState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Some(expected) = &state.expected_auth {
        let actual = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if actual != expected {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }

    let session_id = Uuid::now_v7().to_string();
    let (tx, rx) = mpsc::unbounded_channel::<String>();
    state.sessions.insert(session_id.clone(), tx.clone());

    let endpoint_path = format!("/messages?session_id={session_id}");
    let ping_ms = state.ping_interval_ms;
    let st_ping = Arc::clone(&state);

    let init_stream = stream::once(async move {
        Ok::<Event, Infallible>(Event::default().event("endpoint").data(endpoint_path))
    });

    let msg_stream = stream::unfold(rx, move |mut rx| {
        let st = Arc::clone(&st_ping);
        async move {
            if st.silence_enabled.load(Ordering::Acquire) {
                // Simulate half-open silent SSE stream without closing TCP.
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            if ping_ms > 0 {
                match tokio::time::timeout(Duration::from_millis(ping_ms), rx.recv()).await {
                    Ok(Some(payload)) => Some((
                        Ok::<Event, Infallible>(Event::default().event("message").data(payload)),
                        rx,
                    )),
                    Ok(None) => None,
                    Err(_) => Some((
                        Ok::<Event, Infallible>(Event::default().comment("ping")),
                        rx,
                    )),
                }
            } else {
                let payload = rx.recv().await?;
                Some((
                    Ok::<Event, Infallible>(Event::default().event("message").data(payload)),
                    rx,
                ))
            }
        }
    });

    let combined = futures_util::StreamExt::chain(init_stream, msg_stream);
    Sse::new(combined)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(3600)))
        .into_response()
}

async fn mock_messages_handler(
    State(state): State<Arc<MockSseState>>,
    headers: HeaderMap,
    Query(query): Query<SessionQuery>,
    Json(msg): Json<Value>,
) -> impl IntoResponse {
    if let Some(expected) = &state.expected_auth {
        let actual = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if actual != expected {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }

    let is_call = msg.get("method").and_then(Value::as_str) == Some("tools/call");
    if is_call {
        let remaining_fails = state.fail_next_calls.load(Ordering::Acquire);
        if remaining_fails > 0 {
            state.fail_next_calls.fetch_sub(1, Ordering::AcqRel);
            state.call_count.fetch_add(1, Ordering::AcqRel);
            return StatusCode::BAD_GATEWAY.into_response();
        }
    }

    if state.inline_response {
        return match state.handle_rpc(&msg).await {
            Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
            None => StatusCode::ACCEPTED.into_response(),
        };
    }

    let Some(tx) = state.sessions.get(&query.session_id).map(|e| e.clone()) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    tokio::spawn(async move {
        if let Some(resp) = state.handle_rpc(&msg).await {
            let _ = tx.send(resp.to_string());
        }
    });

    StatusCode::ACCEPTED.into_response()
}

struct MockSseServer {
    base_url: String,
    state: Arc<MockSseState>,
    handle: tokio::task::JoinHandle<()>,
}

impl MockSseServer {
    async fn start(state: Arc<MockSseState>) -> Self {
        let router = Router::new()
            .route("/sse", get(mock_sse_handler))
            .route("/messages", post(mock_messages_handler))
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Self {
            base_url: format!("http://{addr}"),
            state,
            handle,
        }
    }

    fn shutdown(self) {
        self.handle.abort();
    }
}

struct TestHarness {
    _guard: MutexGuard<'static, ()>,
    base_url: String,
    state: AppState,
    client: reqwest::Client,
    shutdown_tx: watch::Sender<bool>,
    bg_tasks: Vec<tokio::task::JoinHandle<()>>,
    server_task: tokio::task::JoinHandle<()>,
    server_ids: Vec<String>,
}

impl TestHarness {
    async fn start(mcp_config: McpBusConfig) -> Self {
        let guard = test_mutex().lock().await;
        let redis_url =
            env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
        let database_url = env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://silicore:silicore@127.0.0.1:5432/silicore".to_owned());

        let mut redis = redis::Client::open(redis_url.as_str())
            .expect("valid redis url")
            .get_connection_manager()
            .await
            .expect("connect to redis");

        let server_ids: Vec<String> = mcp_config
            .servers
            .iter()
            .map(|s| s.server_id.clone())
            .collect();
        for sid in &server_ids {
            let _: () = redis::cmd("DEL")
                .arg(mcp_server_state(sid))
                .arg(mcp_server_tools(sid))
                .arg(mcp_rate_limit(sid))
                .query_async(&mut redis)
                .await
                .unwrap();
        }

        let pg = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database_url)
            .await
            .expect("connect to postgres");

        let mcp = McpRegistry::empty(redis.clone());
        mcp.apply_config(mcp_config)
            .await
            .expect("valid MCP config should apply");

        let state = AppState::with_mcp(redis, pg, KernelConfig::default(), mcp);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bg_tasks = spawn_background_tasks(state.clone(), shutdown_rx);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_router(state.clone());
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Self {
            _guard: guard,
            base_url: format!("http://{addr}"),
            state,
            client: reqwest::Client::new(),
            shutdown_tx,
            bg_tasks,
            server_task,
            server_ids,
        }
    }

    async fn wait_server_status(
        &self,
        server_id: &str,
        target: PeripheralState,
        timeout: Duration,
    ) -> McpServerSummary {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let resp = self
                .client
                .get(format!("{}/v1/mcp/servers", self.base_url))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let servers: Vec<McpServerSummary> = resp.json().await.unwrap();
            if let Some(s) = servers.iter().find(|s| s.server_id == server_id)
                && s.status == target
            {
                return s.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for server {server_id} status {target:?}; last={servers:?}"
            );
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        self.server_task.abort();
        for h in self.bg_tasks {
            let _ = h.await;
        }
        self.state.mcp.shutdown_all().await;

        let mut redis = self.state.redis.clone();
        for sid in &self.server_ids {
            let _: () = redis::cmd("DEL")
                .arg(mcp_server_state(sid))
                .arg(mcp_server_tools(sid))
                .arg(mcp_rate_limit(sid))
                .query_async(&mut redis)
                .await
                .unwrap();
        }
    }
}

fn sse_config(
    server_id: &str,
    endpoint_url: String,
    headers_secret_ref: Option<String>,
    heartbeat_timeout_ms: u64,
    limits: PeripheralLimits,
    circuit_breaker: CircuitBreakerConfig,
    tool_policies: BTreeMap<String, ToolPolicy>,
) -> McpServerConfig {
    McpServerConfig {
        server_id: server_id.to_owned(),
        transport: McpTransport::Sse {
            endpoint_url,
            headers_secret_ref,
            connect_timeout_ms: 2000,
            heartbeat_timeout_ms,
        },
        limits,
        circuit_breaker,
        tool_policies,
    }
}

fn default_limits() -> PeripheralLimits {
    PeripheralLimits {
        max_concurrent_calls: 16,
        requests_per_second: 100.0,
        burst: 100.0,
        default_timeout_ms: 5000,
        max_response_bytes: 16_384,
    }
}

fn default_cb() -> CircuitBreakerConfig {
    CircuitBreakerConfig {
        failure_threshold: 5,
        window_ms: 30_000,
        cooldown_ms: 5_000,
    }
}

#[tokio::test]
async fn sse_handshake_auth_headers_tool_call_and_redis_cache() {
    let _env_guard = env_mutex().lock().await;
    let secret_env = "SILICORE_PHASE32_SSE_HEADERS";
    // SAFETY: Serialized with `env_mutex()` and removed before returning.
    unsafe {
        env::set_var(secret_env, r#"{"Authorization":"Bearer phase32-secret"}"#);
    }

    let mock = MockSseServer::start(Arc::new(MockSseState::new(
        Some("Bearer phase32-secret".to_owned()),
        0,
        false,
    )))
    .await;

    let sid = "sse_auth_test";
    let cfg = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![sse_config(
            sid,
            format!("{}/sse", mock.base_url),
            Some(format!("env:{secret_env}")),
            5000,
            default_limits(),
            default_cb(),
            BTreeMap::new(),
        )],
    };
    let h = TestHarness::start(cfg).await;
    let summary = h
        .wait_server_status(sid, PeripheralState::Ready, Duration::from_secs(5))
        .await;
    assert_eq!(summary.transport_type, "sse");
    assert_eq!(summary.cached_tool_count, 2);

    let out = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": "hello-sse" }),
            mcp_permissions: vec![format!("{sid}:echo")],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    match out {
        BusCallOutcome::Ok { content, .. } => {
            assert_eq!(content[0]["text"], "hello-sse");
        }
        other => panic!("expected Ok from SSE echo, got {other:?}"),
    }

    let mut redis = h.state.redis.clone();
    let state_hash: BTreeMap<String, String> = redis::cmd("HGETALL")
        .arg(mcp_server_state(sid))
        .query_async(&mut redis)
        .await
        .unwrap();
    assert_eq!(state_hash.get("status").map(String::as_str), Some("READY"));
    assert_eq!(state_hash.get("transport").map(String::as_str), Some("sse"));
    // Secret must never be persisted to Redis.
    let serialized = serde_json::to_string(&state_hash).unwrap();
    assert!(!serialized.contains("phase32-secret"));

    let tools_hash: BTreeMap<String, String> = redis::cmd("HGETALL")
        .arg(mcp_server_tools(sid))
        .query_async(&mut redis)
        .await
        .unwrap();
    assert!(tools_hash.contains_key("echo"));
    assert!(tools_hash.contains_key("destructive_wipe"));

    h.shutdown().await;
    mock.shutdown();
    // SAFETY: Serialized with `env_mutex()`.
    unsafe {
        env::remove_var(secret_env);
    }
}

#[tokio::test]
async fn sse_keepalive_survives_pings_and_reconnects_after_silence() {
    let mock = MockSseServer::start(Arc::new(MockSseState::new(None, 300, false))).await;

    let sid = "sse_keepalive_test";
    let cfg = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![sse_config(
            sid,
            format!("{}/sse", mock.base_url),
            None,
            1000,
            default_limits(),
            default_cb(),
            BTreeMap::new(),
        )],
    };
    let h = TestHarness::start(cfg).await;
    h.wait_server_status(sid, PeripheralState::Ready, Duration::from_secs(5))
        .await;

    // Periodic `: ping` comments keep stream alive past heartbeat_timeout_ms (1000 ms).
    tokio::time::sleep(Duration::from_millis(1350)).await;
    let servers: Vec<McpServerSummary> = h
        .client
        .get(format!("{}/v1/mcp/servers", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cur = servers.iter().find(|s| s.server_id == sid).unwrap();
    assert_eq!(cur.status, PeripheralState::Ready);
    assert_eq!(cur.failure_count, 0);

    // Silence the stream past heartbeat_timeout_ms while a tool call is in-flight.
    mock.state.tool_delay_ms.store(3000, Ordering::Release);
    mock.state.silence_enabled.store(true, Ordering::Release);

    let bus = h.state.mcp_bus.clone();
    let inflight = tokio::spawn(async move {
        bus.execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": "during-silence" }),
            mcp_permissions: vec![format!("{sid}:echo")],
            remaining_task_timeout: Some(Duration::from_secs(4)),
            traceparent: None,
        })
        .await
    });

    match inflight.await.unwrap() {
        BusCallOutcome::InfrastructureFault { error_code, .. } => {
            assert_eq!(error_code, "ERR_MCP_TRANSPORT_BROKEN");
        }
        other => panic!("expected ERR_MCP_TRANSPORT_BROKEN on silence, got {other:?}"),
    }

    // Restore stream liveness and verify automatic reconnect back to READY.
    mock.state.tool_delay_ms.store(0, Ordering::Release);
    mock.state.silence_enabled.store(false, Ordering::Release);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let servers: Vec<McpServerSummary> = h
            .client
            .get(format!("{}/v1/mcp/servers", h.base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let cur = servers.iter().find(|s| s.server_id == sid).unwrap();
        // Transport reconnects to READY, while the circuit breaker reports DEGRADED until a
        // subsequent tool call succeeds and clears the single recorded transport failure.
        if cur.failure_count >= 1
            && matches!(
                cur.status,
                PeripheralState::Ready | PeripheralState::Degraded
            )
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for SSE reconnect, last={cur:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let recovered = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": "back-online" }),
            mcp_permissions: vec![format!("{sid}:echo")],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    match recovered {
        BusCallOutcome::Ok { content, .. } => {
            assert_eq!(content[0]["text"], "back-online");
        }
        other => panic!("expected Ok after SSE reconnect, got {other:?}"),
    }

    // After the successful call, effective status must recover from DEGRADED to READY.
    h.wait_server_status(sid, PeripheralState::Ready, Duration::from_secs(2))
        .await;

    h.shutdown().await;
    mock.shutdown();
}

#[tokio::test]
async fn default_deny_permissions_and_schema_validation_block_before_peripheral() {
    let mock = MockSseServer::start(Arc::new(MockSseState::new(None, 0, true))).await;

    let mut tool_policies = BTreeMap::new();
    tool_policies.insert(
        "destructive_wipe".to_owned(),
        ToolPolicy {
            requires_explicit_grant: true,
            timeout_ms: None,
        },
    );

    let sid = "mock";
    let cfg = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![sse_config(
            sid,
            format!("{}/sse", mock.base_url),
            None,
            5000,
            default_limits(),
            default_cb(),
            tool_policies,
        )],
    };
    let h = TestHarness::start(cfg).await;
    h.wait_server_status(sid, PeripheralState::Ready, Duration::from_secs(5))
        .await;

    // 1. Wildcard grants echo.
    let ok = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": "allowed" }),
            mcp_permissions: vec!["mock:*".to_owned()],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    assert!(matches!(ok, BusCallOutcome::Ok { .. }));
    assert_eq!(mock.state.call_count.load(Ordering::Acquire), 1);

    // 2. Wildcard denies destructive_wipe (requires_explicit_grant: true) with 0 peripheral calls.
    let denied = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "destructive_wipe".to_owned(),
            arguments: json!({ "target": "prod" }),
            mcp_permissions: vec!["mock:*".to_owned()],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    assert!(matches!(
        denied,
        BusCallOutcome::PermissionDenied {
            error_code: "ERR_MCP_PERMISSION_DENIED",
            ..
        }
    ));
    assert_eq!(mock.state.destructive_calls.load(Ordering::Acquire), 0);
    assert_eq!(mock.state.call_count.load(Ordering::Acquire), 1);

    // 3. Explicit grant succeeds.
    let explicit_ok = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "destructive_wipe".to_owned(),
            arguments: json!({ "target": "staging" }),
            mcp_permissions: vec!["mock:destructive_wipe".to_owned()],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    assert!(matches!(explicit_ok, BusCallOutcome::Ok { .. }));
    assert_eq!(mock.state.destructive_calls.load(Ordering::Acquire), 1);

    // 4. Schema mismatch rejects pre-dispatch with /text pointer and keeps breaker READY.
    let bad_args = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": 12345 }),
            mcp_permissions: vec!["mock:echo".to_owned()],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    match bad_args {
        BusCallOutcome::ToolApplicationError {
            error_code,
            message,
            ..
        } => {
            assert_eq!(error_code, "ERR_MCP_SCHEMA_INVALID");
            assert!(
                message.contains("/text"),
                "expected /text JSON pointer in {message:?}"
            );
        }
        other => panic!("expected ERR_MCP_SCHEMA_INVALID, got {other:?}"),
    }
    assert_eq!(mock.state.call_count.load(Ordering::Acquire), 2);
    let statuses = h.state.mcp.list_servers().await;
    assert_eq!(statuses[0].status, PeripheralState::Ready);

    h.shutdown().await;
    mock.shutdown();
}

#[tokio::test]
async fn tier1_circuit_breaker_trips_rejects_and_recovers_via_half_open() {
    let mock = MockSseServer::start(Arc::new(MockSseState::new(None, 0, true))).await;
    mock.state.fail_next_calls.store(2, Ordering::Release);

    let sid = "cb_test";
    let cfg = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![sse_config(
            sid,
            format!("{}/sse", mock.base_url),
            None,
            5000,
            default_limits(),
            CircuitBreakerConfig {
                failure_threshold: 2,
                window_ms: 5000,
                cooldown_ms: 1000,
            },
            BTreeMap::new(),
        )],
    };
    let h = TestHarness::start(cfg).await;
    h.wait_server_status(sid, PeripheralState::Ready, Duration::from_secs(5))
        .await;

    for _ in 0..2 {
        let res = h
            .state
            .mcp_bus
            .execute_tool_call(ToolCallRequest {
                server: sid.to_owned(),
                tool: "echo".to_owned(),
                arguments: json!({ "text": "fail" }),
                mcp_permissions: vec![format!("{sid}:echo")],
                remaining_task_timeout: None,
                traceparent: None,
            })
            .await;
        assert!(matches!(
            res,
            BusCallOutcome::InfrastructureFault {
                error_code: "ERR_MCP_TRANSPORT_BROKEN",
                ..
            }
        ));
    }

    let servers: Vec<McpServerSummary> = h
        .client
        .get(format!("{}/v1/mcp/servers", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        servers.iter().find(|s| s.server_id == sid).unwrap().status,
        PeripheralState::CircuitOpen
    );

    // 3rd call rejected immediately without hitting peripheral.
    let calls_before = mock.state.call_count.load(Ordering::Acquire);
    let open_res = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": "blocked" }),
            mcp_permissions: vec![format!("{sid}:echo")],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    assert!(matches!(
        open_res,
        BusCallOutcome::InfrastructureFault {
            error_code: "ERR_MCP_CIRCUIT_OPEN",
            ..
        }
    ));
    assert_eq!(mock.state.call_count.load(Ordering::Acquire), calls_before);

    // After cooldown_ms, a single HALF_OPEN probe succeeds and restores READY.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let probe_res = h
        .state
        .mcp_bus
        .execute_tool_call(ToolCallRequest {
            server: sid.to_owned(),
            tool: "echo".to_owned(),
            arguments: json!({ "text": "probe-ok" }),
            mcp_permissions: vec![format!("{sid}:echo")],
            remaining_task_timeout: None,
            traceparent: None,
        })
        .await;
    assert!(matches!(probe_res, BusCallOutcome::Ok { .. }));
    h.wait_server_status(sid, PeripheralState::Ready, Duration::from_secs(2))
        .await;

    h.shutdown().await;
    mock.shutdown();
}

#[tokio::test]
async fn tier2_concurrency_semaphore_caps_parallel_calls() {
    let mock = MockSseServer::start(Arc::new(MockSseState::new(None, 0, true))).await;
    mock.state.tool_delay_ms.store(200, Ordering::Release);

    let sid = "sem_test";
    let limits = PeripheralLimits {
        max_concurrent_calls: 2,
        requests_per_second: 100.0,
        burst: 100.0,
        default_timeout_ms: 5000,
        max_response_bytes: 16_384,
    };
    let bus = McpBus::new(Arc::new(NoopRateLimiter), None);

    struct DummyClient {
        server_id: String,
        mock: Arc<MockSseState>,
    }
    #[async_trait]
    impl McpTransportClient for DummyClient {
        fn server_id(&self) -> &str {
            &self.server_id
        }
        fn transport_type(&self) -> &'static str {
            "sse"
        }
        fn state(&self) -> PeripheralState {
            PeripheralState::Ready
        }
        fn failure_count(&self) -> u64 {
            0
        }
        fn last_probe_ms(&self) -> Option<u64> {
            None
        }
        fn cached_tools(&self) -> Vec<McpToolDefinition> {
            serde_json::from_value(MockSseState::tools_list_json()["tools"].clone()).unwrap()
        }
        async fn call_tool(
            &self,
            tool: &str,
            arguments: Value,
            _timeout: Duration,
        ) -> Result<McpCallOutput, silicore_mcp::McpTransportError> {
            let cur = self.mock.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            self.mock.peak_in_flight.fetch_max(cur, Ordering::AcqRel);
            tokio::time::sleep(Duration::from_millis(200)).await;
            self.mock.in_flight.fetch_sub(1, Ordering::AcqRel);
            Ok(McpCallOutput {
                content: json!([{ "type": "text", "text": format!("{tool}:{arguments}") }]),
                is_error: false,
                latency_ms: 200,
            })
        }
        async fn shutdown(&self) -> Result<(), silicore_mcp::McpTransportError> {
            Ok(())
        }
    }

    bus.register_server(
        sse_config(
            sid,
            format!("{}/sse", mock.base_url),
            None,
            5000,
            limits,
            default_cb(),
            BTreeMap::new(),
        ),
        Arc::new(DummyClient {
            server_id: sid.to_owned(),
            mock: Arc::clone(&mock.state),
        }),
    );

    let mut handles = Vec::new();
    for i in 0..6 {
        let bus = bus.clone();
        handles.push(tokio::spawn(async move {
            bus.execute_tool_call(ToolCallRequest {
                server: sid.to_owned(),
                tool: "echo".to_owned(),
                arguments: json!({ "text": format!("c-{i}") }),
                mcp_permissions: vec![format!("{sid}:echo")],
                remaining_task_timeout: None,
                traceparent: None,
            })
            .await
        }));
    }

    for h in handles {
        assert!(matches!(h.await.unwrap(), BusCallOutcome::Ok { .. }));
    }
    assert_eq!(mock.state.peak_in_flight.load(Ordering::Acquire), 2);
    mock.shutdown();
}

#[tokio::test]
async fn tier3_redis_lua_token_bucket_throttles_burst() {
    let _guard = test_mutex().lock().await;
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let mut redis = redis::Client::open(redis_url.as_str())
        .unwrap()
        .get_connection_manager()
        .await
        .unwrap();

    let sid = format!("tb_{}", Uuid::now_v7().simple());
    let rl_key = mcp_rate_limit(&sid);
    let _: () = redis::cmd("DEL")
        .arg(&rl_key)
        .query_async(&mut redis)
        .await
        .unwrap();

    let limiter = Arc::new(RedisTokenBucketLimiter::new(redis.clone()));
    let bus = McpBus::new(limiter, None);

    struct FastClient {
        server_id: String,
    }
    #[async_trait]
    impl McpTransportClient for FastClient {
        fn server_id(&self) -> &str {
            &self.server_id
        }
        fn transport_type(&self) -> &'static str {
            "stdio"
        }
        fn state(&self) -> PeripheralState {
            PeripheralState::Ready
        }
        fn failure_count(&self) -> u64 {
            0
        }
        fn last_probe_ms(&self) -> Option<u64> {
            None
        }
        fn cached_tools(&self) -> Vec<McpToolDefinition> {
            serde_json::from_value(MockSseState::tools_list_json()["tools"].clone()).unwrap()
        }
        async fn call_tool(
            &self,
            _tool: &str,
            arguments: Value,
            _timeout: Duration,
        ) -> Result<McpCallOutput, silicore_mcp::McpTransportError> {
            Ok(McpCallOutput {
                content: arguments,
                is_error: false,
                latency_ms: 1,
            })
        }
        async fn shutdown(&self) -> Result<(), silicore_mcp::McpTransportError> {
            Ok(())
        }
    }

    bus.register_server(
        McpServerConfig {
            server_id: sid.clone(),
            transport: McpTransport::Stdio {
                command: "noop".to_owned(),
                args: vec![],
                env_allowlist: vec![],
                env_secret_refs: BTreeMap::new(),
                working_dir: None,
                shutdown_grace_ms: 1000,
            },
            limits: PeripheralLimits {
                max_concurrent_calls: 8,
                requests_per_second: 5.0,
                burst: 2.0,
                default_timeout_ms: 5000,
                max_response_bytes: 16_384,
            },
            circuit_breaker: default_cb(),
            tool_policies: BTreeMap::new(),
        },
        Arc::new(FastClient {
            server_id: sid.clone(),
        }),
    );

    let start = Instant::now();
    let mut waits = Vec::new();
    for i in 0..5 {
        let out = bus
            .execute_tool_call(ToolCallRequest {
                server: sid.clone(),
                tool: "echo".to_owned(),
                arguments: json!({ "text": format!("tb-{i}") }),
                mcp_permissions: vec![format!("{sid}:echo")],
                remaining_task_timeout: None,
                traceparent: None,
            })
            .await;
        match out {
            BusCallOutcome::Ok {
                rate_limit_wait_ms, ..
            } => waits.push(rate_limit_wait_ms),
            other => panic!("expected Ok under token bucket, got {other:?}"),
        }
    }
    let elapsed = start.elapsed();

    let immediate = waits.iter().filter(|&&w| w == 0).count();
    let throttled = waits.iter().filter(|&&w| w > 0).count();
    assert!(
        immediate >= 2,
        "expected >= 2 immediate burst calls, waits={waits:?}"
    );
    assert!(
        throttled >= 2,
        "expected subsequent calls to throttle, waits={waits:?}"
    );
    // 5 calls with burst=2, rate=5/s require >= 3 * 200ms = 600ms (allow minor scheduling jitter).
    assert!(
        elapsed >= Duration::from_millis(500),
        "expected token bucket pacing >= 500ms, got {elapsed:?} (waits={waits:?})"
    );

    let _: () = redis::cmd("DEL")
        .arg(&rl_key)
        .query_async(&mut redis)
        .await
        .unwrap();
}
