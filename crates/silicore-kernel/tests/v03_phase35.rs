use std::collections::BTreeMap;
use std::env;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use serde_json::{Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, RetryPolicy, TaskDag, TaskNode};
use silicore_kernel::build_router;
use silicore_kernel::llm_adapter::{LlmClientConfig, execute_l1_frame};
use silicore_kernel::planner::{PlannerConfig, compile_dag, submit_dag};
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig};
use silicore_kernel::worker::{ExecutionErrorCode, WorkerOutcome};
use silicore_mem::{ContinuationTurn, L1Frame, L1ToolSchema, ToolResultEnvelope, ToolResultStatus};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::watch;
use uuid::Uuid;

struct MockOpenAiState {
    captured_requests: Mutex<Vec<Value>>,
    responses: Mutex<Vec<(StatusCode, Value)>>,
    calls: AtomicUsize,
}

impl MockOpenAiState {
    fn new(responses: Vec<(StatusCode, Value)>) -> Self {
        Self {
            captured_requests: Mutex::new(Vec::new()),
            responses: Mutex::new(responses),
            calls: AtomicUsize::new(0),
        }
    }
}

async fn mock_chat_completions(
    State(state): State<Arc<MockOpenAiState>>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    state.captured_requests.lock().unwrap().push(body);
    let idx = state.calls.fetch_add(1, Ordering::AcqRel);
    let queue = state.responses.lock().unwrap();
    let (status, payload) = queue.get(idx).cloned().unwrap_or((
        StatusCode::INTERNAL_SERVER_ERROR,
        json!({ "error": "no queued response" }),
    ));
    (status, Json(payload))
}

async fn start_mock_openai(
    responses: Vec<(StatusCode, Value)>,
) -> (String, Arc<MockOpenAiState>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(MockOpenAiState::new(responses));
    let router = Router::new()
        .route("/v1/chat/completions", post(mock_chat_completions))
        .with_state(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}/v1"), state, handle)
}

fn sample_frame(allowed_tools: Vec<L1ToolSchema>, continuation: Vec<ContinuationTurn>) -> L1Frame {
    let mut expected_write_versions = BTreeMap::new();
    expected_write_versions.insert("out.summary".to_owned(), 0);
    L1Frame {
        job_id: Uuid::now_v7(),
        task_id: "summarize".to_owned(),
        attempt: 1,
        instruction: "Call echo if available, then return summary.".to_owned(),
        slices: vec![],
        allowed_tools,
        continuation,
        read_versions: BTreeMap::new(),
        expected_write_versions,
        max_output_tokens: 512,
    }
}

#[tokio::test]
async fn llm_adapter_tool_call_roundtrip_final_output_and_usage() {
    let tool_resp = json!({
        "choices": [{
            "finish_reason": "tool_calls",
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_abc123",
                    "type": "function",
                    "function": {
                        "name": "mcp__mock__echo",
                        "arguments": "{\"text\":\"hello world\"}"
                    }
                }]
            }
        }],
        "usage": {
            "prompt_tokens": 120,
            "completion_tokens": 30,
            "prompt_tokens_details": { "cached_tokens": 40 }
        }
    });

    let final_resp = json!({
        "choices": [{
            "finish_reason": "stop",
            "message": {
                "role": "assistant",
                "content": "```json\n{\"out.summary\": \"echoed hello world\"}\n```"
            }
        }],
        "usage": {
            "prompt_tokens": 200,
            "completion_tokens": 20,
            "prompt_tokens_details": { "cached_tokens": 100 }
        }
    });

    let (base_url, mock_state, handle) = start_mock_openai(vec![
        (StatusCode::OK, tool_resp),
        (StatusCode::OK, final_resp),
    ])
    .await;

    let http = reqwest::Client::new();
    let cfg = LlmClientConfig {
        base_url,
        api_key: None,
        model_id: "mock-llm".to_owned(),
        temperature: 0.1,
        strict_json_schema: true,
        request_timeout_ms: 5000,
    };
    let worker_id = Uuid::now_v7();
    let allowed = vec![L1ToolSchema {
        server: "mock".to_owned(),
        name: "echo".to_owned(),
        description: Some("Echo text".to_owned()),
        input_schema: json!({
            "type": "object",
            "required": ["text"],
            "properties": { "text": { "type": "string" } }
        }),
    }];

    // Turn 1: expects OpenAI-safe tool name `mcp__mock__echo` and decodes back to `mock:echo`.
    let frame1 = sample_frame(allowed.clone(), vec![]);
    let res1 = execute_l1_frame(&http, &cfg, worker_id, &frame1).await;
    assert_eq!(res1.usage.prompt_tokens, 120);
    assert_eq!(res1.usage.cached_tokens, 40);
    assert_eq!(res1.usage.completion_tokens, 30);

    let (assistant_msg, tool_calls) = match res1.outcome {
        WorkerOutcome::McpToolCall {
            assistant_message,
            tool_calls,
        } => (assistant_message, tool_calls),
        other => panic!("expected McpToolCall, got {other:?}"),
    };
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_calls[0].server, "mock");
    assert_eq!(tool_calls[0].tool, "echo");
    assert_eq!(tool_calls[0].arguments["text"], "hello world");

    // Verify outbound turn 1 omitted response_format (because tools were present) and sanitized name.
    {
        let reqs = mock_state.captured_requests.lock().unwrap();
        let fn_name = reqs[0]["tools"][0]["function"]["name"].as_str().unwrap();
        assert_eq!(fn_name, "mcp__mock__echo");
        assert!(reqs[0].get("response_format").is_none());
    }

    // Turn 2: replay continuation turn with matching tool_call_id and expect FinalOutput.
    let cont = vec![ContinuationTurn {
        round: 1,
        assistant_message: Value::Object(assistant_msg),
        tool_results: vec![ToolResultEnvelope {
            call_id: "call_abc123".to_owned(),
            status: ToolResultStatus::Ok,
            error_code: None,
            latency_ms: 12,
            truncated: false,
            spill_key: None,
            content: json!("hello world"),
        }],
    }];
    let frame2 = sample_frame(allowed, cont);
    let res2 = execute_l1_frame(&http, &cfg, worker_id, &frame2).await;
    assert_eq!(res2.usage.prompt_tokens, 200);
    assert_eq!(res2.usage.cached_tokens, 100);
    assert_eq!(res2.usage.completion_tokens, 20);

    match res2.outcome {
        WorkerOutcome::FinalOutput { artifacts } => {
            assert_eq!(
                artifacts.get("out.summary"),
                Some(&json!("echoed hello world"))
            );
        }
        other => panic!("expected FinalOutput, got {other:?}"),
    }

    // Verify turn 2 included role=tool message matching tool_call_id.
    {
        let reqs = mock_state.captured_requests.lock().unwrap();
        let msgs = reqs[1]["messages"].as_array().unwrap();
        let tool_msg = msgs
            .iter()
            .find(|m| m["role"] == "tool")
            .expect("role=tool msg");
        assert_eq!(tool_msg["tool_call_id"], "call_abc123");
    }

    handle.abort();
}

#[tokio::test]
async fn llm_adapter_error_classification_maps_all_failure_modes() {
    let responses = vec![
        (
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "error": "rate limit" }),
        ),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "upstream down" }),
        ),
        (
            StatusCode::OK,
            json!({
                "choices": [{
                    "finish_reason": "content_filter",
                    "message": { "role": "assistant", "content": null }
                }]
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "choices": [{
                    "finish_reason": "stop",
                    "message": { "role": "assistant", "content": "not json" }
                }]
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "choices": [{
                    "finish_reason": "stop",
                    "message": { "role": "assistant", "content": "{\"wrong.key\": 1}" }
                }]
            }),
        ),
        (
            StatusCode::BAD_REQUEST,
            json!({ "error": { "message": "This model's maximum context length is 8192 tokens." } }),
        ),
    ];

    let (base_url, _mock, handle) = start_mock_openai(responses).await;
    let http = reqwest::Client::new();
    let cfg = LlmClientConfig {
        base_url,
        api_key: Some("secret-not-logged".to_owned()),
        model_id: "mock-llm".to_owned(),
        temperature: 0.0,
        strict_json_schema: true,
        request_timeout_ms: 5000,
    };
    let worker_id = Uuid::now_v7();
    let frame = sample_frame(vec![], vec![]);

    let expected = [
        (ExecutionErrorCode::RateLimited, true),
        (ExecutionErrorCode::UpstreamTimeout, true),
        (ExecutionErrorCode::ModelRefusal, true),
        (ExecutionErrorCode::SchemaViolation, true),
        (ExecutionErrorCode::SchemaViolation, true),
        (ExecutionErrorCode::ContextOverflow, false),
    ];

    for (want_code, want_retryable) in expected {
        let res = execute_l1_frame(&http, &cfg, worker_id, &frame).await;
        match res.outcome {
            WorkerOutcome::ExecutionError {
                error_code,
                retryable,
                message,
            } => {
                assert_eq!(error_code, want_code, "message={message}");
                assert_eq!(retryable, want_retryable, "message={message}");
                assert!(!message.contains("secret-not-logged"));
            }
            other => panic!("expected ExecutionError({want_code:?}), got {other:?}"),
        }
    }

    handle.abort();
}

fn valid_dag_json(goal: &str) -> String {
    serde_json::to_string(&TaskDag {
        job_id: Uuid::now_v7(),
        goal: goal.to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 45_000,
            max_wall_time_ms: 120_000,
            max_cost_usd: 0.25,
        },
        nodes: vec![TaskNode {
            id: "step_one".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "Produce summary".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["out.summary".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    })
    .unwrap()
}

fn cyclic_dag_json() -> String {
    json!({
        "job_id": Uuid::now_v7(),
        "goal": "Cyclic",
        "global_budget": { "max_tokens": 10000, "max_wall_time_ms": 10000, "max_cost_usd": 0.1 },
        "nodes": [
            {
                "id": "a",
                "capability": "fast_extract",
                "priority": 100,
                "depends_on": ["b"],
                "instruction": "A",
                "memory_reads": [],
                "memory_writes": [],
                "timeout_ms": 5000
            },
            {
                "id": "b",
                "capability": "fast_extract",
                "priority": 100,
                "depends_on": ["a"],
                "instruction": "B",
                "memory_reads": [],
                "memory_writes": [],
                "timeout_ms": 5000
            }
        ]
    })
    .to_string()
}

#[tokio::test]
async fn planner_compiles_valid_dag_repairs_once_and_rejects_double_invalid() {
    // 1. Valid DAG on attempt 1 + submit to live kernel.
    let (base_url1, _m1, h1) = start_mock_openai(vec![(
        StatusCode::OK,
        json!({
            "choices": [{ "message": { "content": valid_dag_json("Valid goal") } }],
            "usage": { "total_tokens": 150 }
        }),
    )])
    .await;

    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let database_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://silicore:silicore@127.0.0.1:5432/silicore".to_owned());
    let redis = redis::Client::open(redis_url.as_str())
        .unwrap()
        .get_connection_manager()
        .await
        .unwrap();
    let pg = PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    let state = AppState::new(redis, pg, KernelConfig::default());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let bg = spawn_background_tasks(state.clone(), shutdown_rx);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kernel_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });

    let http = reqwest::Client::new();
    let out1 = compile_dag(
        &http,
        &PlannerConfig {
            goal: "Valid goal".to_owned(),
            kernel_url: kernel_url.clone(),
            base_url: base_url1,
            api_key: None,
            model_id: "planner-v1".to_owned(),
            max_tokens: 45_000,
            max_wall_time_ms: 120_000,
            max_cost_usd: 0.25,
            initial_context: BTreeMap::new(),
            skip_discovery: false,
            request_timeout_ms: 5000,
        },
    )
    .await
    .expect("attempt 1 valid DAG");
    assert_eq!(out1.attempts, 1);
    assert_eq!(out1.planner_tokens, 150);

    let accepted = submit_dag(&http, &kernel_url, &out1.dag)
        .await
        .expect("submit to live kernel");
    assert_eq!(accepted["job_id"], out1.dag.job_id.to_string());
    h1.abort();

    // 2. Cyclic DAG on attempt 1 -> repair retry on attempt 2 succeeds.
    let (base_url2, m2, h2) = start_mock_openai(vec![
        (
            StatusCode::OK,
            json!({
                "choices": [{ "message": { "content": cyclic_dag_json() } }],
                "usage": { "total_tokens": 110 }
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "choices": [{ "message": { "content": valid_dag_json("Repaired goal") } }],
                "usage": { "total_tokens": 140 }
            }),
        ),
    ])
    .await;

    let out2 = compile_dag(
        &http,
        &PlannerConfig {
            goal: "Repaired goal".to_owned(),
            kernel_url: kernel_url.clone(),
            base_url: base_url2,
            api_key: None,
            model_id: "planner-v1".to_owned(),
            max_tokens: 45_000,
            max_wall_time_ms: 120_000,
            max_cost_usd: 0.25,
            initial_context: BTreeMap::new(),
            skip_discovery: true,
            request_timeout_ms: 5000,
        },
    )
    .await
    .expect("attempt 2 repaired DAG");
    assert_eq!(out2.attempts, 2);
    assert_eq!(out2.planner_tokens, 250);
    {
        let reqs = m2.captured_requests.lock().unwrap();
        let repair_prompt = reqs[1]["messages"][3]["content"].as_str().unwrap();
        assert!(
            repair_prompt.contains("cycle"),
            "repair prompt should carry exact cycle error, got: {repair_prompt}"
        );
    }
    h2.abort();

    // 3. Invalid DAG on both attempts fails cleanly.
    let (base_url3, _m3, h3) = start_mock_openai(vec![
        (
            StatusCode::OK,
            json!({
                "choices": [{ "message": { "content": cyclic_dag_json() } }],
                "usage": { "total_tokens": 50 }
            }),
        ),
        (
            StatusCode::OK,
            json!({
                "choices": [{ "message": { "content": cyclic_dag_json() } }],
                "usage": { "total_tokens": 50 }
            }),
        ),
    ])
    .await;

    let err3 = compile_dag(
        &http,
        &PlannerConfig {
            goal: "Always cyclic".to_owned(),
            kernel_url,
            base_url: base_url3,
            api_key: None,
            model_id: "planner-v1".to_owned(),
            max_tokens: 45_000,
            max_wall_time_ms: 120_000,
            max_cost_usd: 0.25,
            initial_context: BTreeMap::new(),
            skip_discovery: true,
            request_timeout_ms: 5000,
        },
    )
    .await
    .expect_err("double-invalid must fail");
    assert!(err3.to_string().contains("2 attempt(s)"));
    h3.abort();

    let _ = shutdown_tx.send(true);
    server.abort();
    for handle in bg {
        let _ = handle.await;
    }
}
