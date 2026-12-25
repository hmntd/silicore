use std::collections::BTreeMap;
use std::convert::Infallible;
use std::env;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::Stream;
use serde_json::{Map, Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, MemorySliceRef, RetryPolicy, TaskDag, TaskNode};
use silicore_kernel::build_router;
use silicore_kernel::mcp::{McpRegistry, McpServerSummary};
use silicore_kernel::otel::{OtelConfig, spawn_otel_exporter};
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig};
use silicore_kernel::worker::{
    CorePricing, CoreRegistration, McpToolCall, SupportedFeatures, TokenUsage,
    WorkerExecutionResult, WorkerOutcome,
};
use silicore_mcp::{
    BusDefaults, CircuitBreakerConfig, McpBusConfig, McpServerConfig, McpTransport,
    McpTransportClient, PeripheralLimits, PeripheralState, SsePeripheralSupervisor,
    StdioPeripheralSupervisor, format_traceparent,
};
use silicore_mem::{L1Frame, job_events, mcp_rate_limit, mcp_server_state, mcp_server_tools};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, MutexGuard, mpsc, watch};
use uuid::Uuid;

fn test_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn mock_mcp_bin() -> &'static PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let bin_name = if cfg!(windows) {
            "silicore-mock-mcp.exe"
        } else {
            "silicore-mock-mcp"
        };
        if let Ok(exe) = env::current_exe() {
            for ancestor in exe.ancestors().skip(1) {
                let candidate = ancestor.join(bin_name);
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
        let target_root = env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"));
        let profile = if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        };
        let path = target_root.join(profile).join(bin_name);
        if !path.is_file() {
            let mut cmd = Command::new("cargo");
            cmd.args(["build", "-p", "silicore-mcp", "--bin", "silicore-mock-mcp"]);
            if !cfg!(debug_assertions) {
                cmd.arg("--release");
            }
            let status = cmd.status().expect("cargo build silicore-mock-mcp");
            assert!(status.success(), "building silicore-mock-mcp failed");
        }
        path
    })
}

#[derive(Clone, Default)]
struct MockOtlpState {
    batches: Arc<Mutex<Vec<Value>>>,
}

async fn mock_otlp_traces(
    State(state): State<MockOtlpState>,
    Json(payload): Json<Value>,
) -> StatusCode {
    state.batches.lock().await.push(payload);
    StatusCode::OK
}

struct MockSseTraceState {
    captured_meta_tp: Arc<Mutex<Option<String>>>,
    captured_header_tp: Arc<Mutex<Option<String>>>,
    connected_once: AtomicBool,
}

async fn mock_sse_stream(
    State(_state): State<Arc<MockSseTraceState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(8);
    let _ = tx
        .send(Ok(Event::default().event("endpoint").data("/messages")))
        .await;
    tokio::spawn(async move {
        // Keep channel open until client disconnects.
        tx.closed().await;
    });
    Sse::new(ReceiverStream { rx }).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(5))
            .text("ping"),
    )
}

struct ReceiverStream {
    rx: mpsc::Receiver<Result<Event, Infallible>>,
}

impl Stream for ReceiverStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

async fn mock_sse_messages(
    State(state): State<Arc<MockSseTraceState>>,
    headers: HeaderMap,
    Json(msg): Json<Value>,
) -> Json<Value> {
    let _ = state.connected_once.swap(true, Ordering::Relaxed);
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    match method {
        "initialize" => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2025-11-25",
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "mock-sse-tp", "version": "0.4.0" }
            }
        })),
        "tools/list" => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [{
                    "name": "echo",
                    "description": "echo",
                    "inputSchema": {
                        "type": "object",
                        "required": ["text"],
                        "properties": { "text": { "type": "string" } },
                        "additionalProperties": false
                    }
                }]
            }
        })),
        "tools/call" => {
            let meta_tp = msg
                .get("params")
                .and_then(|p| p.get("_meta"))
                .and_then(|m| m.get("traceparent"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let hdr_tp = headers
                .get("traceparent")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            *state.captured_meta_tp.lock().await = meta_tp;
            *state.captured_header_tp.lock().await = hdr_tp;
            let text = msg
                .get("params")
                .and_then(|p| p.get("arguments"))
                .and_then(|a| a.get("text"))
                .and_then(Value::as_str)
                .unwrap_or("");
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": text }],
                    "isError": false
                }
            }))
        }
        _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
    }
}

fn find_attr<'a>(span: &'a Value, key: &str) -> Option<&'a Value> {
    span.get("attributes")?
        .as_array()?
        .iter()
        .find(|attr| attr.get("key").and_then(Value::as_str) == Some(key))
        .and_then(|attr| attr.get("value"))
}

fn attr_str<'a>(span: &'a Value, key: &str) -> Option<&'a str> {
    find_attr(span, key)?.get("stringValue")?.as_str()
}

fn attr_int(span: &Value, key: &str) -> Option<i64> {
    let val = find_attr(span, key)?;
    val.get("intValue")
        .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
}

fn collect_spans(batches: &[Value]) -> Vec<Value> {
    let mut out = Vec::new();
    for batch in batches {
        if let Some(rs_arr) = batch.get("resourceSpans").and_then(Value::as_array) {
            for rs in rs_arr {
                if let Some(ss_arr) = rs.get("scopeSpans").and_then(Value::as_array) {
                    for ss in ss_arr {
                        if let Some(spans) = ss.get("spans").and_then(Value::as_array) {
                            out.extend(spans.iter().cloned());
                        }
                    }
                }
            }
        }
    }
    out
}

fn span_kind_num(span: &Value) -> i64 {
    match span.get("kind") {
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
        Some(Value::String(s)) => match s.as_str() {
            "SPAN_KIND_INTERNAL" => 1,
            "SPAN_KIND_SERVER" => 2,
            "SPAN_KIND_CLIENT" => 3,
            _ => 0,
        },
        _ => 0,
    }
}

#[test]
fn format_traceparent_validates_and_formats() {
    let valid_trace = "4bf92f3577b34da6a3ce929d0e0e4736";
    let valid_span = "00f067aa0ba902b7";
    assert_eq!(
        format_traceparent(valid_trace, valid_span),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned())
    );
    assert_eq!(format_traceparent("short", valid_span), None);
    assert_eq!(format_traceparent(valid_trace, "short"), None);
    assert_eq!(
        format_traceparent(&valid_trace.to_uppercase(), valid_span),
        None
    );
    assert_eq!(
        format_traceparent("00000000000000000000000000000000", valid_span),
        None
    );
    assert_eq!(format_traceparent(valid_trace, "0000000000000000"), None);
}

#[tokio::test]
async fn traceparent_propagates_over_stdio_and_sse_transports() {
    let expected_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    // 1. stdio transport -> silicore-mock-mcp
    let stdio_cfg = McpServerConfig {
        server_id: "tp_stdio".to_owned(),
        transport: McpTransport::Stdio {
            command: mock_mcp_bin().to_string_lossy().into_owned(),
            args: vec![],
            env_allowlist: vec![],
            env_secret_refs: BTreeMap::new(),
            working_dir: None,
            shutdown_grace_ms: 1500,
        },
        limits: PeripheralLimits {
            max_concurrent_calls: 4,
            requests_per_second: 50.0,
            burst: 50.0,
            default_timeout_ms: 5000,
            max_response_bytes: 16_384,
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 5,
            window_ms: 30_000,
            cooldown_ms: 1000,
        },
        tool_policies: BTreeMap::new(),
    };
    let stdio_sup = StdioPeripheralSupervisor::spawn(stdio_cfg, None).expect("spawn stdio");
    assert!(
        stdio_sup
            .wait_for_state(PeripheralState::Ready, Duration::from_secs(5))
            .await
    );
    let out = McpTransportClient::call_tool_with_traceparent(
        &stdio_sup,
        "echo",
        json!({ "text": "hello-tp" }),
        Duration::from_secs(3),
        Some(expected_tp),
    )
    .await
    .expect("stdio echo");
    assert_eq!(
        out.content[0]["received_traceparent"],
        json!(expected_tp),
        "stdio transport must deliver params._meta.traceparent"
    );
    let _ = stdio_sup.shutdown().await;

    // 2. SSE transport -> in-process mock SSE MCP server
    let sse_state = Arc::new(MockSseTraceState {
        captured_meta_tp: Arc::new(Mutex::new(None)),
        captured_header_tp: Arc::new(Mutex::new(None)),
        connected_once: AtomicBool::new(false),
    });
    let app = Router::new()
        .route("/sse", get(mock_sse_stream))
        .route("/messages", post(mock_sse_messages))
        .with_state(Arc::clone(&sse_state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let sse_cfg = McpServerConfig {
        server_id: "tp_sse".to_owned(),
        transport: McpTransport::Sse {
            endpoint_url: format!("http://{addr}/sse"),
            headers_secret_ref: None,
            connect_timeout_ms: 3000,
            heartbeat_timeout_ms: 10_000,
        },
        limits: PeripheralLimits {
            max_concurrent_calls: 4,
            requests_per_second: 50.0,
            burst: 50.0,
            default_timeout_ms: 5000,
            max_response_bytes: 16_384,
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 5,
            window_ms: 30_000,
            cooldown_ms: 1000,
        },
        tool_policies: BTreeMap::new(),
    };
    let sse_sup = SsePeripheralSupervisor::spawn(sse_cfg, None).expect("spawn sse");
    assert!(
        sse_sup
            .wait_for_state(PeripheralState::Ready, Duration::from_secs(5))
            .await
    );
    let sse_out = McpTransportClient::call_tool_with_traceparent(
        &sse_sup,
        "echo",
        json!({ "text": "hello-sse-tp" }),
        Duration::from_secs(3),
        Some(expected_tp),
    )
    .await
    .expect("sse echo");
    assert_eq!(sse_out.content[0]["text"], json!("hello-sse-tp"));
    assert_eq!(
        sse_state.captured_meta_tp.lock().await.as_deref(),
        Some(expected_tp),
        "SSE transport must send params._meta.traceparent"
    );
    assert_eq!(
        sse_state.captured_header_tp.lock().await.as_deref(),
        Some(expected_tp),
        "SSE transport must send HTTP traceparent header"
    );
    let _ = sse_sup.shutdown().await;
    server_task.abort();
}

async fn start_kernel(
    with_mock_mcp: bool,
    otel_endpoint: Option<String>,
) -> (
    MutexGuard<'static, ()>,
    String,
    AppState,
    reqwest::Client,
    watch::Sender<bool>,
    Vec<tokio::task::JoinHandle<()>>,
    tokio::task::JoinHandle<()>,
    String,
) {
    let guard = test_mutex().lock().await;
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let database_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://silicore:silicore@127.0.0.1:5432/silicore".to_owned());

    let mut redis = redis::Client::open(redis_url.as_str())
        .expect("valid redis url")
        .get_connection_manager()
        .await
        .expect("connect to redis");
    let pg = PgPoolOptions::new()
        .max_connections(8)
        .connect(&database_url)
        .await
        .expect("connect to postgres");
    silicore_kernel::archiver::ensure_telemetry_schema(&pg)
        .await
        .expect("ensure telemetry schema");

    let server_id = format!("p42_{}", &Uuid::now_v7().simple().to_string()[..8]);
    let _: () = redis::cmd("DEL")
        .arg(silicore_mem::RETRY_QUEUE_KEY)
        .arg(silicore_mem::ACTIVE_JOBS_KEY)
        .arg(silicore_mem::IO_DEADLINES_KEY)
        .arg(mcp_server_state(&server_id))
        .arg(mcp_server_tools(&server_id))
        .arg(mcp_rate_limit(&server_id))
        .query_async(&mut redis)
        .await
        .unwrap();
    for cap in CapabilityClass::ALL {
        let _: () = redis::cmd("DEL")
            .arg(silicore_mem::run_queue(cap))
            .arg(silicore_mem::core_pool(cap))
            .query_async(&mut redis)
            .await
            .unwrap();
    }

    let mcp = McpRegistry::empty(redis.clone());
    let state = AppState::with_mcp(
        redis.clone(),
        pg,
        KernelConfig {
            lease_ttl_ms: 6_000,
            reaper_interval_ms: 500,
            sweeper_interval_ms: 100,
            io_sweeper_interval_ms: 250,
            dispatch_poll_ms: 20,
        },
        mcp,
    );

    if with_mock_mcp {
        let cfg = McpBusConfig {
            bus_defaults: BusDefaults {
                max_io_rounds: 4,
                spill_preview_bytes: 512,
            },
            servers: vec![McpServerConfig {
                server_id: server_id.clone(),
                transport: McpTransport::Stdio {
                    command: mock_mcp_bin().to_string_lossy().into_owned(),
                    args: vec![],
                    env_allowlist: vec![],
                    env_secret_refs: BTreeMap::new(),
                    working_dir: None,
                    shutdown_grace_ms: 1500,
                },
                limits: PeripheralLimits {
                    max_concurrent_calls: 8,
                    requests_per_second: 100.0,
                    burst: 100.0,
                    default_timeout_ms: 5000,
                    max_response_bytes: 16_384,
                },
                circuit_breaker: CircuitBreakerConfig {
                    failure_threshold: 5,
                    window_ms: 30_000,
                    cooldown_ms: 1000,
                },
                tool_policies: BTreeMap::new(),
            }],
        };
        state.mcp.apply_config(cfg).await.expect("apply mcp cfg");
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut bg_tasks = spawn_background_tasks(state.clone(), shutdown_rx.clone());
    if let Some(endpoint) = otel_endpoint {
        let otel_cfg = OtelConfig {
            endpoint,
            protocol: "http/json".to_owned(),
            service_name: "silicore-kernel-test".to_owned(),
            schema_url: "https://opentelemetry.io/schemas/1.42.0".to_owned(),
        };
        bg_tasks.push(spawn_otel_exporter(state.clone(), otel_cfg, shutdown_rx));
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let router_state = state.clone();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(router_state)).await;
    });
    let client = reqwest::Client::new();

    if with_mock_mcp {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let servers: Vec<McpServerSummary> = client
                .get(format!("{base_url}/v1/mcp/servers"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if servers
                .iter()
                .any(|s| s.server_id == server_id && s.status == PeripheralState::Ready)
            {
                break;
            }
            assert!(Instant::now() < deadline, "mock server did not reach READY");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    (
        guard,
        base_url,
        state,
        client,
        shutdown_tx,
        bg_tasks,
        server_task,
        server_id,
    )
}

#[tokio::test]
async fn otel_genai_otlp_exporter_emits_parented_spans_without_content_leak() {
    let otlp_state = MockOtlpState::default();
    let otlp_app = Router::new()
        .route("/v1/traces", post(mock_otlp_traces))
        .with_state(otlp_state.clone());
    let otlp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let otlp_addr = otlp_listener.local_addr().unwrap();
    let otlp_server = tokio::spawn(async move {
        let _ = axum::serve(otlp_listener, otlp_app).await;
    });

    let (_guard, base_url, state, client, shutdown_tx, bg_tasks, server_task, server_id) =
        start_kernel(true, Some(format!("http://{otlp_addr}"))).await;

    let worker_id = Uuid::now_v7();
    let reg = CoreRegistration {
        worker_id,
        capability: CapabilityClass::FastExtract,
        provider: "openai-test".to_owned(),
        model_id: "gpt-otel-test".to_owned(),
        max_concurrent_threads: 2,
        max_l1_tokens: 16_384,
        reserved_output_tokens: 1024,
        pricing: CorePricing {
            input_usd_per_1m: 1.0,
            cached_input_usd_per_1m: 0.1,
            output_usd_per_1m: 2.0,
        },
        supported_features: SupportedFeatures {
            strict_json_schema: true,
            tool_calling: true,
            prompt_caching: true,
        },
    };
    assert_eq!(
        client
            .post(format!("{base_url}/v1/cores/register"))
            .json(&reg)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );

    let secret_sentinel = "OTEL_SECRET_SENTINEL_NEVER_EXPORT_9911";
    let mut initial_context = BTreeMap::new();
    initial_context.insert("ctx.secret".to_owned(), json!(secret_sentinel));

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "OTel GenAI span hierarchy test".to_owned(),
        global_budget: GlobalBudget {
            max_tokens: 10_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        initial_context,
        nodes: vec![TaskNode {
            id: "otel_task".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "Run echo and commit".to_owned(),
            memory_reads: vec![MemorySliceRef {
                key: "ctx.secret".to_owned(),
                max_tokens: 64,
                required: true,
            }],
            memory_writes: vec!["otel.out".to_owned()],
            mcp_permissions: vec![format!("{server_id}:echo")],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    assert_eq!(
        client
            .post(format!("{base_url}/v1/jobs"))
            .json(&dag)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    let frame1: L1Frame = client
        .get(format!(
            "{base_url}/v1/cores/{worker_id}/next?timeout_ms=5000"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let mut echo_args = Map::new();
    echo_args.insert("text".to_owned(), json!(secret_sentinel));
    let mcp_call = WorkerExecutionResult {
        job_id,
        task_id: "otel_task".to_owned(),
        worker_id,
        attempt: frame1.attempt,
        usage: TokenUsage {
            prompt_tokens: 120,
            cached_tokens: 0,
            completion_tokens: 30,
            latency_ms: 10,
        },
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: Map::new(),
            tool_calls: vec![McpToolCall {
                call_id: "otel_echo_1".to_owned(),
                server: server_id.clone(),
                tool: "echo".to_owned(),
                arguments: echo_args,
            }],
        },
    };
    assert_eq!(
        client
            .post(format!("{base_url}/v1/tasks/result"))
            .json(&mcp_call)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["status"],
        "SUSPENDED_IO"
    );

    let frame2: L1Frame = client
        .get(format!(
            "{base_url}/v1/cores/{worker_id}/next?timeout_ms=5000"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut arts = BTreeMap::new();
    arts.insert("otel.out".to_owned(), json!(secret_sentinel));
    assert_eq!(
        client
            .post(format!("{base_url}/v1/tasks/result"))
            .json(&WorkerExecutionResult {
                job_id,
                task_id: "otel_task".to_owned(),
                worker_id,
                attempt: frame2.attempt,
                usage: TokenUsage {
                    prompt_tokens: 180,
                    cached_tokens: 40,
                    completion_tokens: 25,
                    latency_ms: 10,
                },
                outcome: WorkerOutcome::FinalOutput { artifacts: arts },
            })
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["status"],
        "COMPLETED"
    );

    state.telemetry.flush().await;

    let deadline = Instant::now() + Duration::from_secs(10);
    let job_id_str = job_id.to_string();
    let (job_span, chat_span, tool_span, mmu_span) = loop {
        let batches = otlp_state.batches.lock().await.clone();
        let all_spans = collect_spans(&batches);
        let j = all_spans
            .iter()
            .find(|s| {
                s.get("name").and_then(Value::as_str) == Some("invoke_agent silicore.job")
                    && attr_str(s, "gen_ai.agent.id") == Some(job_id_str.as_str())
            })
            .cloned();
        if let Some(js) = j {
            let tid = js.get("traceId").and_then(Value::as_str).unwrap_or("");
            let job_sid = js.get("spanId").and_then(Value::as_str).unwrap_or("");
            let cs = all_spans
                .iter()
                .find(|s| {
                    s.get("traceId").and_then(Value::as_str) == Some(tid)
                        && attr_str(s, "gen_ai.operation.name") == Some("chat")
                        && s.get("parentSpanId").and_then(Value::as_str) == Some(job_sid)
                })
                .cloned();
            let ts = all_spans
                .iter()
                .find(|s| {
                    s.get("traceId").and_then(Value::as_str) == Some(tid)
                        && attr_str(s, "gen_ai.operation.name") == Some("execute_tool")
                        && attr_str(s, "gen_ai.tool.call.id") == Some("otel_echo_1")
                })
                .cloned();
            let ms = all_spans
                .iter()
                .find(|s| {
                    s.get("traceId").and_then(Value::as_str) == Some(tid)
                        && s.get("name").and_then(Value::as_str)
                            == Some("silicore.mmu.l3_cas_commit")
                })
                .cloned();
            if let (Some(c), Some(t), Some(m)) = (cs, ts, ms) {
                break (js, c, t, m);
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for OTLP spans; saw {:?}",
            all_spans
                .iter()
                .filter_map(|s| s.get("name").and_then(Value::as_str))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    // Verify exact RFC-004 §3.2 span kinds, attributes, and parenting.
    let trace_id = job_span.get("traceId").and_then(Value::as_str).unwrap();
    assert_eq!(span_kind_num(&job_span), 2, "invoke_agent must be SERVER");
    assert_eq!(
        attr_str(&job_span, "gen_ai.operation.name"),
        Some("invoke_agent")
    );
    assert_eq!(
        attr_str(&job_span, "gen_ai.agent.id"),
        Some(job_id_str.as_str())
    );
    assert_eq!(attr_int(&job_span, "silicore.dag.nodes"), Some(1));

    assert_eq!(
        chat_span.get("traceId").and_then(Value::as_str),
        Some(trace_id)
    );
    assert_eq!(span_kind_num(&chat_span), 3, "chat must be CLIENT");
    assert_eq!(
        attr_str(&chat_span, "silicore.core.capability"),
        Some("fast_extract")
    );

    assert_eq!(
        tool_span.get("traceId").and_then(Value::as_str),
        Some(trace_id)
    );
    assert_eq!(span_kind_num(&tool_span), 3, "execute_tool must be CLIENT");
    assert_eq!(
        tool_span.get("parentSpanId").and_then(Value::as_str),
        chat_span.get("spanId").and_then(Value::as_str),
        "execute_tool must be parented to the task span"
    );
    assert_eq!(attr_str(&tool_span, "gen_ai.tool.name"), Some("echo"));
    assert_eq!(
        attr_str(&tool_span, "silicore.mcp.server"),
        Some(server_id.as_str())
    );

    assert_eq!(
        mmu_span.get("traceId").and_then(Value::as_str),
        Some(trace_id)
    );
    assert_eq!(
        span_kind_num(&mmu_span),
        1,
        "silicore.mmu.* must be INTERNAL"
    );
    assert_eq!(attr_str(&mmu_span, "silicore.mem.key"), Some("otel.out"));
    assert_eq!(attr_str(&mmu_span, "silicore.mem.tier"), Some("L3"));
    assert_eq!(attr_str(&mmu_span, "silicore.cas.result"), Some("ok"));

    // Verify strict content redaction across entire exported OTLP payload.
    let all_json = serde_json::to_string(&*otlp_state.batches.lock().await).unwrap();
    assert!(!all_json.contains("gen_ai.input.messages"));
    assert!(!all_json.contains("gen_ai.output.messages"));
    assert!(!all_json.contains(secret_sentinel));

    let _ = shutdown_tx.send(true);
    for h in bg_tasks {
        let _ = h.await;
    }
    server_task.abort();
    otlp_server.abort();
    state.mcp.shutdown_all().await;
    state.telemetry.shutdown().await;
    let mut redis = state.redis.clone();
    let _: () = redis::cmd("DEL")
        .arg(job_events(job_id))
        .arg(mcp_server_state(&server_id))
        .arg(mcp_server_tools(&server_id))
        .arg(mcp_rate_limit(&server_id))
        .query_async(&mut redis)
        .await
        .unwrap();
}

#[tokio::test]
async fn cors_preflight_and_recent_jobs_endpoint() {
    let (_guard, base_url, state, client, shutdown_tx, bg_tasks, server_task, server_id) =
        start_kernel(false, None).await;

    // 1. CORS preflight check on SSE endpoint.
    let preflight = client
        .request(
            reqwest::Method::OPTIONS,
            format!("{base_url}/v1/telemetry/stream"),
        )
        .header("Origin", "http://localhost:5173")
        .header("Access-Control-Request-Method", "GET")
        .header("Access-Control-Request-Headers", "Last-Event-ID")
        .send()
        .await
        .unwrap();
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("http://localhost:5173")
    );
    let allow_headers = preflight
        .headers()
        .get("access-control-allow-headers")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    assert!(
        allow_headers.contains("last-event-id"),
        "expected last-event-id in {allow_headers}"
    );

    // 2. Submit two jobs and verify GET /v1/jobs?limit=5 returns newest first.
    let job_a = Uuid::now_v7();
    let job_b = Uuid::now_v7();
    for (jid, goal) in [(job_a, "first job"), (job_b, "second job")] {
        let dag = TaskDag {
            job_id: jid,
            goal: goal.to_owned(),
            global_budget: GlobalBudget {
                max_tokens: 1000,
                max_wall_time_ms: 30_000,
                max_cost_usd: 1.0,
            },
            initial_context: BTreeMap::new(),
            nodes: vec![TaskNode {
                id: "t1".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: "work".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            }],
        };
        assert_eq!(
            client
                .post(format!("{base_url}/v1/jobs"))
                .json(&dag)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::ACCEPTED
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let list_body: Value = client
        .get(format!("{base_url}/v1/jobs?limit=5"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let jobs = list_body["jobs"].as_array().expect("jobs array");
    assert!(jobs.len() >= 2);
    let ids: Vec<&str> = jobs
        .iter()
        .filter_map(|j| j.get("job_id").and_then(Value::as_str))
        .collect();
    let pos_b = ids.iter().position(|id| *id == job_b.to_string()).unwrap();
    let pos_a = ids.iter().position(|id| *id == job_a.to_string()).unwrap();
    assert!(
        pos_b < pos_a,
        "newest job_b must appear before job_a: {ids:?}"
    );

    let _ = shutdown_tx.send(true);
    for h in bg_tasks {
        let _ = h.await;
    }
    server_task.abort();
    state.mcp.shutdown_all().await;
    state.telemetry.shutdown().await;
    let mut redis = state.redis.clone();
    let _: () = redis::cmd("DEL")
        .arg(job_events(job_a))
        .arg(job_events(job_b))
        .arg(mcp_server_state(&server_id))
        .arg(mcp_server_tools(&server_id))
        .arg(mcp_rate_limit(&server_id))
        .query_async(&mut redis)
        .await
        .unwrap();
}
