use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::env;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use redis::Value as RedisValue;
use serde_json::{Map, Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, MemorySliceRef, RetryPolicy, TaskDag, TaskNode};
use silicore_kernel::build_router;
use silicore_kernel::mcp::{McpRegistry, McpServerSummary};
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig, now_ms};
use silicore_kernel::telemetry::{
    EventCategory, EventType, KernelTelemetryEvent, Severity, TelemetryCommand, TelemetryDraft,
    TelemetryEmitter, capture_content_enabled, new_span_id, new_trace_id, redact_payload,
};
use silicore_kernel::worker::{
    CoreHealth, CoreHeartbeat, CorePricing, CoreRegistration, McpToolCall, SupportedFeatures,
    TokenUsage, WorkerExecutionResult, WorkerOutcome,
};
use silicore_mcp::{
    BusDefaults, CircuitBreakerConfig, McpBusConfig, McpServerConfig, McpTransport,
    PeripheralLimits, PeripheralState,
};
use silicore_mem::{
    L1Frame, TELEMETRY_GLOBAL_STREAM, job_events, mcp_rate_limit, mcp_server_state,
    mcp_server_tools,
};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::watch;
use uuid::Uuid;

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

fn load_telemetry_validator() -> jsonschema::Validator {
    let schema_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../schemas/telemetry-event.schema.json");
    let raw = std::fs::read_to_string(&schema_path).expect("read telemetry-event.schema.json");
    let schema: Value = serde_json::from_str(&raw).expect("parse telemetry-event.schema.json");
    jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&schema)
        .expect("compile telemetry-event.schema.json")
}

fn parse_stream_entries(raw: RedisValue) -> Vec<(String, BTreeMap<String, String>)> {
    let RedisValue::Array(entries) = raw else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries {
        let RedisValue::Array(parts) = entry else {
            continue;
        };
        if parts.len() != 2 {
            continue;
        }
        let id = match &parts[0] {
            RedisValue::BulkString(b) => String::from_utf8_lossy(b).into_owned(),
            _ => continue,
        };
        let mut fields = BTreeMap::new();
        if let RedisValue::Array(kvs) = &parts[1] {
            for [k, v] in kvs.as_chunks::<2>().0 {
                if let (RedisValue::BulkString(k), RedisValue::BulkString(v)) = (k, v) {
                    fields.insert(
                        String::from_utf8_lossy(k).into_owned(),
                        String::from_utf8_lossy(v).into_owned(),
                    );
                }
            }
        }
        out.push((id, fields));
    }
    out
}

fn is_lower_hex(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[test]
fn telemetry_emitter_backpressure_redaction_and_w3c_ids() {
    let (emitter, mut rx) = TelemetryEmitter::with_capacity_for_test(2);
    assert!(!capture_content_enabled());
    assert!(!emitter.capture_content());

    for idx in 0..5u64 {
        emitter.emit(TelemetryDraft::new(
            new_trace_id(),
            new_span_id(),
            None,
            None,
            None,
            None,
            EventCategory::Memory,
            EventType::L1Assembled,
            Severity::Info,
            json!({
                "token_count": idx,
                "truncated_tokens": 0,
                "tier": "L1",
                "prompt": "SECRET_PROMPT_LEAK",
                "content": "SECRET_CONTENT_LEAK",
                "arguments": { "nested_secret": "nope" },
                "authorization": "Bearer sk-secret",
                "headers": { "x-api-key": "nope" },
                "secret": "top-secret",
                "api_key": "sk-1234",
                "token": "tok-1234",
                "password": "pw",
                "raw_payload": "raw",
            }),
        ));
    }

    assert_eq!(
        emitter.dropped_total(),
        3,
        "non-blocking try_send must drop overflow rather than blocking"
    );

    let first = rx.try_recv().expect("first queued event");
    let TelemetryCommand::Event(draft) = first else {
        panic!("expected TelemetryCommand::Event");
    };
    let obj = draft.payload.as_object().expect("payload object");
    assert_eq!(obj.get("token_count"), Some(&json!(0)));
    assert_eq!(obj.get("truncated_tokens"), Some(&json!(0)));
    assert_eq!(obj.get("tier"), Some(&json!("L1")));
    for forbidden in [
        "prompt",
        "content",
        "arguments",
        "authorization",
        "headers",
        "secret",
        "api_key",
        "token",
        "password",
        "raw_payload",
    ] {
        assert!(
            !obj.contains_key(forbidden),
            "sensitive key {forbidden:?} must be redacted"
        );
    }

    let mut nested = json!({
        "ok": 1,
        "Prompt": "drop-me",
        "nested": { "Authorization": "Bearer X", "keep": true }
    });
    redact_payload(&mut nested);
    assert_eq!(nested, json!({ "ok": 1, "nested": { "keep": true } }));

    let mut traces = BTreeSet::new();
    let mut spans = BTreeSet::new();
    for _ in 0..32 {
        let tid = new_trace_id();
        let sid = new_span_id();
        assert!(is_lower_hex(&tid, 32), "invalid trace_id: {tid}");
        assert!(is_lower_hex(&sid, 16), "invalid span_id: {sid}");
        assert!(traces.insert(tid));
        assert!(spans.insert(sid));
    }
}

#[tokio::test]
async fn telemetry_redis_streams_schema_valid_monotonic_ttl_and_secret_free() {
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

    let server_id = format!("tlm_{}", &Uuid::now_v7().simple().to_string()[..8]);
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

    // Capture current global stream tail so we only inspect events written during this test.
    let tail_raw: RedisValue = redis::cmd("XREVRANGE")
        .arg(TELEMETRY_GLOBAL_STREAM)
        .arg("+")
        .arg("-")
        .arg("COUNT")
        .arg(1)
        .query_async(&mut redis)
        .await
        .unwrap();
    let start_after_id = parse_stream_entries(tail_raw)
        .into_iter()
        .next()
        .map(|(id, _)| id)
        .unwrap_or_else(|| "0-0".to_owned());

    let mcp_cfg = McpBusConfig {
        bus_defaults: BusDefaults {
            max_io_rounds: 4,
            spill_preview_bytes: 512,
        },
        servers: vec![McpServerConfig {
            server_id: server_id.clone(),
            transport: McpTransport::Stdio {
                command: mock_mcp_bin().to_string_lossy().into_owned(),
                args: vec!["--oversized-bytes".to_owned(), "70000".to_owned()],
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
                max_response_bytes: 1024,
            },
            circuit_breaker: CircuitBreakerConfig {
                failure_threshold: 5,
                window_ms: 30_000,
                cooldown_ms: 1000,
            },
            tool_policies: BTreeMap::new(),
        }],
    };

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
    state
        .mcp
        .apply_config(mcp_cfg)
        .await
        .expect("apply mcp cfg");

    let telemetry = state.telemetry.clone();
    let mcp_handle = state.mcp.clone();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let bg_tasks = spawn_background_tasks(state.clone(), shutdown_rx);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(state)).await;
    });
    let client = reqwest::Client::new();

    // Wait for mock MCP server to reach READY (emits MCP_CIRCUIT_TRANSITION).
    let wait_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let resp: Vec<McpServerSummary> = client
            .get(format!("{base_url}/v1/mcp/servers"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp
            .iter()
            .any(|s| s.server_id == server_id && s.status == PeripheralState::Ready)
        {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "server {server_id} did not reach READY: {resp:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Register a worker core and send a heartbeat (emits CORE_REGISTERED + CORE_HEARTBEAT_SUMMARY).
    let worker_id = Uuid::now_v7();
    let reg = CoreRegistration {
        worker_id,
        capability: CapabilityClass::FastExtract,
        provider: "mock".to_owned(),
        model_id: "mock-tlm-v1".to_owned(),
        max_concurrent_threads: 2,
        max_l1_tokens: 8192,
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
        reqwest::StatusCode::CREATED
    );
    let hb = CoreHeartbeat {
        worker_id,
        timestamp_ms: now_ms(),
        active_threads: 0,
        drain_mode: false,
        health: CoreHealth {
            upstream_error_rate_1m: 0.0,
            avg_ttft_ms: 12,
        },
    };
    assert_eq!(
        client
            .post(format!("{base_url}/v1/cores/{worker_id}/heartbeat"))
            .json(&hb)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    // Unique sentinels that MUST NOT appear anywhere in telemetry streams.
    let secret_prompt = "SENTINEL_SECRET_PROMPT_XYZ_987654";
    let secret_init = "SENTINEL_SECRET_INIT_PAYLOAD_ABC_123456";
    let secret_arg = "SENTINEL_SECRET_TOOL_ARG_QWE_555666";
    let secret_artifact = "SENTINEL_SECRET_FINAL_ARTIFACT_RTY_777888";

    let mut initial_context = BTreeMap::new();
    let big_init = format!("{secret_init} {}", "x".repeat(70_000));
    initial_context.insert("ctx.big".to_owned(), Value::String(big_init));

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: format!("Telemetry verification {secret_prompt}"),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        initial_context,
        nodes: vec![
            TaskNode {
                id: "io_node".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 150,
                depends_on: vec![],
                instruction: format!("Read context and call tools: {secret_prompt}"),
                memory_reads: vec![MemorySliceRef {
                    key: "ctx.big".to_owned(),
                    max_tokens: 64,
                    required: true,
                }],
                memory_writes: vec!["io.out".to_owned()],
                mcp_permissions: vec![
                    format!("{server_id}:echo"),
                    format!("{server_id}:read_blob"),
                ],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "final_node".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec!["io_node".to_owned()],
                instruction: "Finalize output".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "io.out".to_owned(),
                    max_tokens: 64,
                    required: true,
                }],
                memory_writes: vec!["final.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
        ],
    };

    assert_eq!(
        client
            .post(format!("{base_url}/v1/jobs"))
            .json(&dag)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );

    // Claim io_node (triggers RAM_PAGED_IN, L1_ASSEMBLED, TASK_DISPATCHED).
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
    assert_eq!(frame1.task_id, "io_node");

    // Submit MCP fan-out containing:
    //  1) read_blob -> oversized response spill (MCP_RESPONSE_SPILLED + RAM_PAGED_OUT)
    //  2) echo with invalid schema (missing required `text` + secret sentinel arg) -> MCP_SCHEMA_REJECTED
    let mut bad_args = Map::new();
    bad_args.insert("wrong_field".to_owned(), json!(secret_arg));
    let mut amsg = Map::new();
    amsg.insert("role".to_owned(), json!("assistant"));
    amsg.insert("content".to_owned(), json!(secret_prompt));
    let mcp_res = WorkerExecutionResult {
        job_id,
        task_id: "io_node".to_owned(),
        worker_id,
        attempt: frame1.attempt,
        usage: TokenUsage {
            prompt_tokens: 400,
            cached_tokens: 0,
            completion_tokens: 50,
            latency_ms: 15,
        },
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: amsg,
            tool_calls: vec![
                McpToolCall {
                    call_id: "call_blob_1".to_owned(),
                    server: server_id.clone(),
                    tool: "read_blob".to_owned(),
                    arguments: Map::new(),
                },
                McpToolCall {
                    call_id: "call_bad_echo".to_owned(),
                    server: server_id.clone(),
                    tool: "echo".to_owned(),
                    arguments: bad_args,
                },
            ],
        },
    };
    let res_body: Value = client
        .post(format!("{base_url}/v1/tasks/result"))
        .json(&mcp_res)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_body["status"], "SUSPENDED_IO");

    // Resumed io_node frame (after fan-in barrier finishes).
    let frame1_resumed: L1Frame = client
        .get(format!(
            "{base_url}/v1/cores/{worker_id}/next?timeout_ms=5000"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(frame1_resumed.task_id, "io_node");
    assert!(!frame1_resumed.continuation.is_empty());

    // Complete io_node with 400 more tokens (total 850 / 1000 = 85% -> triggers BUDGET_THRESHOLD_WARNING).
    let mut io_artifacts = BTreeMap::new();
    io_artifacts.insert("io.out".to_owned(), json!(secret_artifact));
    let io_done = WorkerExecutionResult {
        job_id,
        task_id: "io_node".to_owned(),
        worker_id,
        attempt: frame1_resumed.attempt,
        usage: TokenUsage {
            prompt_tokens: 350,
            cached_tokens: 0,
            completion_tokens: 50,
            latency_ms: 10,
        },
        outcome: WorkerOutcome::FinalOutput {
            artifacts: io_artifacts,
        },
    };
    let io_done_body: Value = client
        .post(format!("{base_url}/v1/tasks/result"))
        .json(&io_done)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(io_done_body["status"], "COMPLETED");

    // Claim and complete final_node (total 900 / 1000 -> JOB_COMPLETED).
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
    assert_eq!(frame2.task_id, "final_node");
    let mut final_artifacts = BTreeMap::new();
    final_artifacts.insert("final.out".to_owned(), json!(secret_artifact));
    let final_done = WorkerExecutionResult {
        job_id,
        task_id: "final_node".to_owned(),
        worker_id,
        attempt: frame2.attempt,
        usage: TokenUsage {
            prompt_tokens: 40,
            cached_tokens: 0,
            completion_tokens: 10,
            latency_ms: 5,
        },
        outcome: WorkerOutcome::FinalOutput {
            artifacts: final_artifacts,
        },
    };
    let final_done_body: Value = client
        .post(format!("{base_url}/v1/tasks/result"))
        .json(&final_done)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(final_done_body["status"], "COMPLETED");

    // Wait deterministically for all queued events to flush to Redis Streams.
    telemetry.flush().await;

    // Validate per-job stream.
    let job_stream_key = job_events(job_id);
    let job_entries_raw: RedisValue = redis::cmd("XRANGE")
        .arg(&job_stream_key)
        .arg("-")
        .arg("+")
        .query_async(&mut redis)
        .await
        .unwrap();
    let job_entries = parse_stream_entries(job_entries_raw);
    assert!(
        !job_entries.is_empty(),
        "expected events in {job_stream_key}"
    );

    // Validate TTL is set on terminal job event stream (86400s).
    let ttl: i64 = redis::cmd("TTL")
        .arg(&job_stream_key)
        .query_async(&mut redis)
        .await
        .unwrap();
    assert!(
        (1..=86_400).contains(&ttl),
        "expected TTL in 1..=86400 on {job_stream_key}, got {ttl}"
    );

    // Validate global stream entries written after start_after_id.
    let global_raw: RedisValue = redis::cmd("XRANGE")
        .arg(TELEMETRY_GLOBAL_STREAM)
        .arg(format!("({start_after_id}"))
        .arg("+")
        .query_async(&mut redis)
        .await
        .unwrap();
    let global_entries = parse_stream_entries(global_raw);
    assert!(
        !global_entries.is_empty(),
        "expected events in {TELEMETRY_GLOBAL_STREAM}"
    );

    let validator = load_telemetry_validator();
    let sentinels = [secret_prompt, secret_init, secret_arg, secret_artifact];

    let mut job_trace_id: Option<String> = None;
    let mut prev_job_seq = 0u64;
    for (_id, fields) in &job_entries {
        let raw_json = fields.get("event").expect("missing event JSON field");
        for sentinel in sentinels {
            assert!(
                !raw_json.contains(sentinel),
                "leaked secret sentinel {sentinel:?} in job telemetry stream: {raw_json}"
            );
        }
        let val: Value = serde_json::from_str(raw_json).expect("valid JSON");
        let errors: Vec<String> = validator
            .iter_errors(&val)
            .map(|e| format!("{}: {e}", e.instance_path))
            .collect();
        assert!(
            errors.is_empty(),
            "job stream schema errors: {errors:#?}\nevent={val}"
        );
        let ev: KernelTelemetryEvent = serde_json::from_value(val).expect("deserialize event");
        assert!(
            ev.seq_id > prev_job_seq,
            "seq_id must strictly increase: {} <= {prev_job_seq}",
            ev.seq_id
        );
        prev_job_seq = ev.seq_id;
        assert_eq!(ev.job_id, Some(job_id));
        match &job_trace_id {
            None => job_trace_id = Some(ev.trace_id.clone()),
            Some(expected) => assert_eq!(&ev.trace_id, expected, "shared trace_id per job"),
        }
    }

    let mut categories = HashSet::new();
    let mut event_types = HashSet::new();
    let mut prev_global_job_seq = 0u64;
    let mut seen_global_seqs = BTreeSet::new();
    for (_id, fields) in &global_entries {
        let raw_json = fields.get("event").expect("missing event JSON field");
        for sentinel in sentinels {
            assert!(
                !raw_json.contains(sentinel),
                "leaked secret sentinel {sentinel:?} in global telemetry stream: {raw_json}"
            );
        }
        let val: Value = serde_json::from_str(raw_json).expect("valid JSON");
        let errors: Vec<String> = validator
            .iter_errors(&val)
            .map(|e| format!("{}: {e}", e.instance_path))
            .collect();
        assert!(
            errors.is_empty(),
            "global stream schema errors: {errors:#?}\nevent={val}"
        );
        let ev: KernelTelemetryEvent = serde_json::from_value(val).expect("deserialize event");
        assert!(
            seen_global_seqs.insert(ev.seq_id),
            "duplicate seq_id {} in global stream",
            ev.seq_id
        );
        if ev.job_id == Some(job_id) {
            assert!(
                ev.seq_id > prev_global_job_seq,
                "global seq_id for job must strictly increase: {} <= {prev_global_job_seq}",
                ev.seq_id
            );
            prev_global_job_seq = ev.seq_id;
        }
        categories.insert(ev.category);
        event_types.insert(ev.event_type);
    }

    for expected_cat in [
        EventCategory::Job,
        EventCategory::Scheduler,
        EventCategory::Core,
        EventCategory::Memory,
        EventCategory::McpBus,
        EventCategory::Security,
    ] {
        assert!(
            categories.contains(&expected_cat),
            "missing category {expected_cat:?}; saw {categories:?}"
        );
    }

    for expected_type in [
        EventType::JobAdmitted,
        EventType::JobCompleted,
        EventType::CoreRegistered,
        EventType::CoreHeartbeatSummary,
        EventType::TaskDispatched,
        EventType::TaskStateChanged,
        EventType::L1Assembled,
        EventType::L3CasCommitted,
        EventType::RamPagedOut,
        EventType::RamPagedIn,
        EventType::McpCircuitTransition,
        EventType::McpCallStarted,
        EventType::McpResponseSpilled,
        EventType::McpCallCompleted,
        EventType::McpSchemaRejected,
        EventType::BudgetThresholdWarning,
    ] {
        assert!(
            event_types.contains(&expected_type),
            "missing event_type {expected_type:?}; saw {event_types:?}"
        );
    }

    // Cleanup.
    let _ = client
        .delete(format!("{base_url}/v1/cores/{worker_id}?force=true"))
        .send()
        .await;
    let _ = shutdown_tx.send(true);
    for h in bg_tasks {
        let _ = h.await;
    }
    server_task.abort();
    mcp_handle.shutdown_all().await;
    telemetry.shutdown().await;
    let _: () = redis::cmd("DEL")
        .arg(&job_stream_key)
        .arg(mcp_server_state(&server_id))
        .arg(mcp_server_tools(&server_id))
        .arg(mcp_rate_limit(&server_id))
        .query_async(&mut redis)
        .await
        .unwrap();
}
