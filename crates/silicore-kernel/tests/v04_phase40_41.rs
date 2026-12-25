use std::collections::{BTreeMap, HashSet};
use std::env;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use redis::Value as RedisValue;
use serde_json::{Map, Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, MemorySliceRef, RetryPolicy, TaskDag, TaskNode};
use silicore_kernel::archiver::ensure_telemetry_schema;
use silicore_kernel::build_router;
use silicore_kernel::mcp::{McpRegistry, McpServerSummary};
use silicore_kernel::metrics::KernelMetrics;
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig, now_ms};
use silicore_kernel::telemetry::{
    EventCategory, EventType, KernelTelemetryEvent, Severity, TelemetryDraft, TelemetryEmitter,
    new_span_id, new_trace_id,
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
    L1Frame, TELEMETRY_GLOBAL_STREAM, job_events, l3_artifact, mcp_rate_limit, mcp_server_state,
    mcp_server_tools,
};
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, MutexGuard, watch};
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

fn parse_stream_events(raw: RedisValue) -> Vec<KernelTelemetryEvent> {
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
        if let RedisValue::Array(kvs) = &parts[1] {
            for [k, v] in kvs.as_chunks::<2>().0 {
                if let (RedisValue::BulkString(kb), RedisValue::BulkString(vb)) = (k, v)
                    && kb.as_slice() == b"event"
                    && let Ok(s) = std::str::from_utf8(vb)
                    && let Ok(ev) = serde_json::from_str::<KernelTelemetryEvent>(s)
                {
                    out.push(ev);
                }
            }
        }
    }
    out
}

fn parse_stream_tail_id(raw: RedisValue) -> String {
    let RedisValue::Array(entries) = raw else {
        return "0-0".to_owned();
    };
    entries
        .first()
        .and_then(|entry| match entry {
            RedisValue::Array(parts) if !parts.is_empty() => match &parts[0] {
                RedisValue::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
                _ => None,
            },
            _ => None,
        })
        .unwrap_or_else(|| "0-0".to_owned())
}

#[derive(Debug, Clone)]
struct SseFrame {
    event: String,
    id: Option<u64>,
    data: String,
}

struct SseReader<S> {
    stream: S,
    buf: String,
}

impl<S, E> SseReader<S>
where
    S: futures_util::Stream<Item = Result<axum::body::Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    fn new(stream: S) -> Self {
        Self {
            stream,
            buf: String::new(),
        }
    }

    async fn next_frame(&mut self, timeout: Duration) -> Option<SseFrame> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(idx) = self.buf.find("\n\n") {
                let raw = self.buf[..idx].to_owned();
                self.buf.drain(..idx + 2);
                let mut event = "message".to_owned();
                let mut id = None;
                let mut data_lines = Vec::new();
                for line in raw.lines() {
                    let line = line.trim_end_matches('\r');
                    if line.starts_with(':') || line.is_empty() {
                        continue;
                    }
                    if let Some(v) = line.strip_prefix("event:") {
                        event = v.trim().to_owned();
                    } else if let Some(v) = line.strip_prefix("id:") {
                        id = v.trim().parse::<u64>().ok();
                    } else if let Some(v) = line.strip_prefix("data:") {
                        data_lines.push(v.trim_start().to_owned());
                    }
                }
                if !data_lines.is_empty() {
                    return Some(SseFrame {
                        event,
                        id,
                        data: data_lines.join("\n"),
                    });
                }
                continue;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, self.stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    self.buf.push_str(&String::from_utf8_lossy(&chunk));
                }
                _ => return None,
            }
        }
    }
}

struct TestHarness {
    _guard: MutexGuard<'static, ()>,
    base_url: String,
    redis: redis::aio::ConnectionManager,
    pg: sqlx::PgPool,
    state: AppState,
    client: reqwest::Client,
    shutdown_tx: watch::Sender<bool>,
    bg_tasks: Vec<tokio::task::JoinHandle<()>>,
    server_task: tokio::task::JoinHandle<()>,
    server_id: String,
}

impl TestHarness {
    async fn start(with_mock_mcp: bool) -> Self {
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
        let pg = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database_url)
            .await
            .expect("connect to postgres");
        ensure_telemetry_schema(&pg)
            .await
            .expect("ensure telemetry schema");

        let server_id = format!("p41_{}", &Uuid::now_v7().simple().to_string()[..8]);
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
            pg.clone(),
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
        let bg_tasks = spawn_background_tasks(state.clone(), shutdown_rx);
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

        Self {
            _guard: guard,
            base_url,
            redis,
            pg,
            state,
            client,
            shutdown_tx,
            bg_tasks,
            server_task,
            server_id,
        }
    }

    async fn register_core(&self, worker_id: Uuid, capability: CapabilityClass, threads: u16) {
        let reg = CoreRegistration {
            worker_id,
            capability,
            provider: "mock".to_owned(),
            model_id: "mock-p41".to_owned(),
            max_concurrent_threads: threads,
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
            self.client
                .post(format!("{}/v1/cores/register", self.base_url))
                .json(&reg)
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::CREATED
        );
    }

    async fn shutdown(mut self, cleanup_keys: Vec<String>) {
        let _ = self.shutdown_tx.send(true);
        for h in self.bg_tasks {
            let _ = h.await;
        }
        self.server_task.abort();
        self.state.mcp.shutdown_all().await;
        self.state.telemetry.shutdown().await;
        let mut cmd = redis::cmd("DEL");
        cmd.arg(mcp_server_state(&self.server_id))
            .arg(mcp_server_tools(&self.server_id))
            .arg(mcp_rate_limit(&self.server_id));
        for k in cleanup_keys {
            cmd.arg(k);
        }
        let _: () = cmd.query_async(&mut self.redis).await.unwrap();
    }
}

#[test]
fn unit_trace_ids_metrics_ratios_and_nonblocking_overflow() {
    let tid = new_trace_id();
    let sid = new_span_id();
    assert_eq!(tid.len(), 32);
    assert!(
        tid.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
    assert_eq!(sid.len(), 16);
    assert!(
        sid.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );

    // Zero-denominator safety: no NaN or Inf.
    let m = KernelMetrics::new();
    let empty_util = BTreeMap::new();
    let zero_rendered = m.render_prometheus(&empty_util);
    assert!(!zero_rendered.contains("NaN"));
    assert!(!zero_rendered.contains("inf"));
    assert!(zero_rendered.contains("# HELP silicore_sched_overhead_ratio"));
    assert!(zero_rendered.contains("# TYPE silicore_routing_tokens_total counter"));
    assert!(zero_rendered.contains("silicore_routing_tokens_total 0"));

    // Non-zero ratios.
    m.record_dispatch_overhead(Duration::from_millis(5));
    m.record_l1_assemble(Duration::from_millis(10));
    m.record_cas_commit(Duration::from_millis(5), true);
    m.record_cas_commit(Duration::from_millis(0), false);
    m.record_job_wall_time_ms(1000);
    m.record_prompt_tokens(1000, 400);
    m.record_l3_reads(3);
    m.record_ram_page_ins(1);
    m.inc_suspended_io_active();
    m.record_core_task_latency_ms(250);
    m.dec_suspended_io_active();
    m.record_suspended_io_duration_ms(500);

    assert!((m.sched_overhead_ratio() - 0.02).abs() < 1e-6);
    assert!((m.prompt_cache_hit_ratio() - 0.4).abs() < 1e-6);
    assert!((m.l3_hit_ratio() - 0.75).abs() < 1e-6);
    assert!((m.cas_conflict_rate() - 0.5).abs() < 1e-6);
    assert!((m.smt_io_hiding_ratio() - 0.5).abs() < 1e-6);
    assert_eq!(m.routing_tokens_total(), 0);

    let mut util = BTreeMap::new();
    util.insert(CapabilityClass::FastExtract, 0.75);
    let rendered = m.render_prometheus(&util);
    assert!(
        rendered.contains("silicore_core_utilization_ratio{capability=\"fast_extract\"} 0.750000")
    );
    assert!(rendered.contains("silicore_telemetry_dropped_total 0"));

    // Non-blocking overflow drop check.
    let (emitter, _paused_rx) = TelemetryEmitter::with_capacity_for_test(2);
    for _ in 0..10 {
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
            json!({ "token_count": 10, "truncated_tokens": 0, "tier": "L1" }),
        ));
    }
    assert!(
        emitter.dropped_total() >= 8,
        "expected >= 8 dropped events, got {}",
        emitter.dropped_total()
    );
}

#[tokio::test]
async fn full_schema_conformance_all_6_categories_and_secret_redaction() {
    let mut h = TestHarness::start(true).await;

    let tail_raw: RedisValue = redis::cmd("XREVRANGE")
        .arg(TELEMETRY_GLOBAL_STREAM)
        .arg("+")
        .arg("-")
        .arg("COUNT")
        .arg(1)
        .query_async(&mut h.redis)
        .await
        .unwrap();
    let _tail_before = parse_stream_tail_id(tail_raw);

    let worker_id = Uuid::now_v7();
    h.register_core(worker_id, CapabilityClass::FastExtract, 2)
        .await;
    let hb = CoreHeartbeat {
        worker_id,
        timestamp_ms: now_ms(),
        active_threads: 0,
        drain_mode: false,
        health: CoreHealth {
            upstream_error_rate_1m: 0.0,
            avg_ttft_ms: 15,
        },
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/cores/{worker_id}/heartbeat", h.base_url))
            .json(&hb)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    let secret_ctx = "TOP_SECRET_INIT_CONTEXT_SENTINEL_401";
    let secret_arg = "TOP_SECRET_MCP_ARG_SENTINEL_402";
    let mut initial_context = BTreeMap::new();
    initial_context.insert(
        "ctx.big".to_owned(),
        Value::String(format!("{secret_ctx} {}", "z".repeat(70_000))),
    );

    // Job 1: exercises L1, RAM page-out/in, valid MCP call, forced CAS conflict, retry, budget >=80%, JOB_COMPLETED.
    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Phase 4.0 full category conformance".to_owned(),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        initial_context,
        nodes: vec![TaskNode {
            id: "main_task".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 150,
            depends_on: vec![],
            instruction: "Run MCP and commit".to_owned(),
            memory_reads: vec![MemorySliceRef {
                key: "ctx.big".to_owned(),
                max_tokens: 64,
                required: true,
            }],
            memory_writes: vec!["out.val".to_owned()],
            mcp_permissions: vec![format!("{}:echo", h.server_id)],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy {
                max_attempts: 2,
                backoff_ms: 50,
                escalate_capability: None,
            },
        }],
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/jobs", h.base_url))
            .json(&dag)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );

    let frame1: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Valid MCP call carrying a secret sentinel in arguments.
    let mut echo_args = Map::new();
    echo_args.insert("text".to_owned(), json!(secret_arg));
    let mut amsg = Map::new();
    amsg.insert("role".to_owned(), json!("assistant"));
    amsg.insert("content".to_owned(), json!("calling echo"));
    let mcp_call = WorkerExecutionResult {
        job_id,
        task_id: "main_task".to_owned(),
        worker_id,
        attempt: frame1.attempt,
        usage: TokenUsage {
            prompt_tokens: 400,
            cached_tokens: 100,
            completion_tokens: 50,
            latency_ms: 10,
        },
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: amsg,
            tool_calls: vec![McpToolCall {
                call_id: "echo_1".to_owned(),
                server: h.server_id.clone(),
                tool: "echo".to_owned(),
                arguments: echo_args,
            }],
        },
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&mcp_call)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["status"],
        "SUSPENDED_IO"
    );

    let resumed: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!resumed.continuation.is_empty());

    // Force a CAS conflict on `out.val` by bumping its version in Redis before submitting FinalOutput.
    let _: () = redis::cmd("HSET")
        .arg(l3_artifact(job_id, "out.val"))
        .arg("version")
        .arg(5)
        .query_async(&mut h.redis)
        .await
        .unwrap();

    let mut arts = BTreeMap::new();
    arts.insert("out.val".to_owned(), json!("ok"));
    let conflict_res = WorkerExecutionResult {
        job_id,
        task_id: "main_task".to_owned(),
        worker_id,
        attempt: resumed.attempt,
        usage: TokenUsage {
            prompt_tokens: 350,
            cached_tokens: 150,
            completion_tokens: 50,
            latency_ms: 5,
        },
        outcome: WorkerOutcome::FinalOutput {
            artifacts: arts.clone(),
        },
    };
    let conflict_body: Value = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&conflict_res)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(conflict_body["cas_conflict"], true);

    // Retry attempt 2 sees version 5 and commits cleanly (total tokens 900/1000 = 90% -> BUDGET_THRESHOLD_WARNING).
    let retry_frame: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(retry_frame.attempt, 2);
    let ok_res = WorkerExecutionResult {
        job_id,
        task_id: "main_task".to_owned(),
        worker_id,
        attempt: retry_frame.attempt,
        usage: TokenUsage {
            prompt_tokens: 40,
            cached_tokens: 0,
            completion_tokens: 10,
            latency_ms: 5,
        },
        outcome: WorkerOutcome::FinalOutput { artifacts: arts },
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&ok_res)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["status"],
        "COMPLETED"
    );

    // Job 2: trigger MCP_PERMISSION_DENIED (SECURITY category).
    let job_sec = Uuid::now_v7();
    let dag_sec = TaskDag {
        job_id: job_sec,
        goal: "Denied tool security event".to_owned(),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        initial_context: BTreeMap::new(),
        nodes: vec![TaskNode {
            id: "denied_node".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "Try forbidden tool".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["sec.out".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/jobs", h.base_url))
            .json(&dag_sec)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );
    let sec_frame: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let denied_call = WorkerExecutionResult {
        job_id: job_sec,
        task_id: "denied_node".to_owned(),
        worker_id,
        attempt: sec_frame.attempt,
        usage: TokenUsage {
            prompt_tokens: 20,
            cached_tokens: 0,
            completion_tokens: 5,
            latency_ms: 2,
        },
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: Map::new(),
            tool_calls: vec![McpToolCall {
                call_id: "deny_1".to_owned(),
                server: h.server_id.clone(),
                tool: "destructive_wipe".to_owned(),
                arguments: Map::new(),
            }],
        },
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&denied_call)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["error_code"],
        "ERR_MCP_PERMISSION_DENIED"
    );

    h.state.telemetry.flush().await;

    let validator = load_telemetry_validator();
    let j1_key = job_events(job_id);
    let j2_key = job_events(job_sec);

    let ttl: i64 = redis::cmd("TTL")
        .arg(&j1_key)
        .query_async(&mut h.redis)
        .await
        .unwrap();
    assert!((1..=86_400).contains(&ttl), "unexpected TTL {ttl}");

    let j1_raw: RedisValue = redis::cmd("XRANGE")
        .arg(&j1_key)
        .arg("-")
        .arg("+")
        .query_async(&mut h.redis)
        .await
        .unwrap();
    let j2_raw: RedisValue = redis::cmd("XRANGE")
        .arg(&j2_key)
        .arg("-")
        .arg("+")
        .query_async(&mut h.redis)
        .await
        .unwrap();
    let global_raw: RedisValue = redis::cmd("XRANGE")
        .arg(TELEMETRY_GLOBAL_STREAM)
        .arg("-")
        .arg("+")
        .query_async(&mut h.redis)
        .await
        .unwrap();

    let j1_events = parse_stream_events(j1_raw);
    let j2_events = parse_stream_events(j2_raw);
    let global_events = parse_stream_events(global_raw);

    assert!(!j1_events.is_empty());
    let mut prev_seq = 0u64;
    let mut cats = HashSet::new();
    let mut types = HashSet::new();
    for ev in &j1_events {
        assert!(ev.seq_id > prev_seq, "seq_id must strictly increase");
        prev_seq = ev.seq_id;
        let val = serde_json::to_value(ev).unwrap();
        let raw = val.to_string();
        assert!(!raw.contains(secret_ctx), "secret_ctx leaked: {raw}");
        assert!(!raw.contains(secret_arg), "secret_arg leaked: {raw}");
        let errs: Vec<String> = validator
            .iter_errors(&val)
            .map(|e| format!("{}: {e}", e.instance_path))
            .collect();
        assert!(errs.is_empty(), "schema errors: {errs:#?}\n{val}");
        cats.insert(ev.category);
        types.insert(ev.event_type);
    }
    for ev in &j2_events {
        let val = serde_json::to_value(ev).unwrap();
        let errs: Vec<String> = validator
            .iter_errors(&val)
            .map(|e| format!("{}: {e}", e.instance_path))
            .collect();
        assert!(errs.is_empty(), "schema errors: {errs:#?}\n{val}");
        cats.insert(ev.category);
        types.insert(ev.event_type);
    }
    for ev in &global_events {
        if ev.worker_id == Some(worker_id) {
            let val = serde_json::to_value(ev).unwrap();
            let errs: Vec<String> = validator
                .iter_errors(&val)
                .map(|e| format!("{}: {e}", e.instance_path))
                .collect();
            assert!(errs.is_empty(), "schema errors: {errs:#?}\n{val}");
            cats.insert(ev.category);
            types.insert(ev.event_type);
        }
    }

    for expected in [
        EventCategory::Job,
        EventCategory::Scheduler,
        EventCategory::Core,
        EventCategory::Memory,
        EventCategory::McpBus,
        EventCategory::Security,
    ] {
        assert!(
            cats.contains(&expected),
            "missing category {expected:?}; saw {cats:?}"
        );
    }
    for expected in [
        EventType::JobAdmitted,
        EventType::JobCompleted,
        EventType::CoreRegistered,
        EventType::CoreHeartbeatSummary,
        EventType::L1Assembled,
        EventType::L3CasCommitted,
        EventType::L3CasConflict,
        EventType::RamPagedOut,
        EventType::RamPagedIn,
        EventType::McpCallStarted,
        EventType::McpCallCompleted,
        EventType::McpPermissionDenied,
        EventType::BudgetThresholdWarning,
    ] {
        assert!(
            types.contains(&expected),
            "missing event_type {expected:?}; saw {types:?}"
        );
    }

    h.shutdown(vec![j1_key, j2_key]).await;
}

#[tokio::test]
async fn sse_snapshot_live_deltas_and_last_event_id_reconnect() {
    let mut h = TestHarness::start(false).await;
    let worker_id = Uuid::now_v7();
    h.register_core(worker_id, CapabilityClass::FastExtract, 1)
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "SSE snapshot and reconnect".to_owned(),
        global_budget: GlobalBudget {
            max_tokens: 10_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        initial_context: BTreeMap::new(),
        nodes: vec![
            TaskNode {
                id: "n1".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: "step 1".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["k1".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "n2".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec!["n1".to_owned()],
                instruction: "step 2".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "k1".to_owned(),
                    max_tokens: 128,
                    required: true,
                }],
                memory_writes: vec!["k2".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
        ],
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/jobs", h.base_url))
            .json(&dag)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );

    // Connect mid-job before n1 finishes.
    let resp1 = h
        .client
        .get(format!(
            "{}/v1/telemetry/stream?job_id={job_id}",
            h.base_url
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp1.status(), reqwest::StatusCode::OK);
    let mut sse1 = SseReader::new(resp1.bytes_stream());

    let snap_frame = sse1
        .next_frame(Duration::from_secs(5))
        .await
        .expect("expected initial snapshot frame");
    assert_eq!(snap_frame.event, "snapshot");
    let snap: Value = serde_json::from_str(&snap_frame.data).unwrap();
    for field in [
        "snapshot_seq_id",
        "cores",
        "run_queues",
        "mcp_servers",
        "jobs",
    ] {
        assert!(
            snap.get(field).is_some(),
            "snapshot missing {field}: {snap}"
        );
    }

    // Drive n1 completion to generate live telemetry deltas.
    let f1: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut a1 = BTreeMap::new();
    a1.insert("k1".to_owned(), json!("v1"));
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&WorkerExecutionResult {
                job_id,
                task_id: "n1".to_owned(),
                worker_id,
                attempt: f1.attempt,
                usage: TokenUsage {
                    prompt_tokens: 50,
                    cached_tokens: 0,
                    completion_tokens: 10,
                    latency_ms: 5,
                },
                outcome: WorkerOutcome::FinalOutput { artifacts: a1 },
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    let first_delta = sse1
        .next_frame(Duration::from_secs(5))
        .await
        .expect("expected live telemetry delta");
    assert_eq!(first_delta.event, "telemetry");
    let seq_a = first_delta.id.expect("delta frame must carry id");
    drop(sse1);

    // Finish n2 while disconnected.
    let f2: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut a2 = BTreeMap::new();
    a2.insert("k2".to_owned(), json!("v2"));
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&WorkerExecutionResult {
                job_id,
                task_id: "n2".to_owned(),
                worker_id,
                attempt: f2.attempt,
                usage: TokenUsage {
                    prompt_tokens: 60,
                    cached_tokens: 20,
                    completion_tokens: 10,
                    latency_ms: 5,
                },
                outcome: WorkerOutcome::FinalOutput { artifacts: a2 },
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
    h.state.telemetry.flush().await;

    let jkey = job_events(job_id);
    let expected_raw: RedisValue = redis::cmd("XRANGE")
        .arg(&jkey)
        .arg("-")
        .arg("+")
        .query_async(&mut h.redis)
        .await
        .unwrap();
    let expected_seqs: Vec<u64> = parse_stream_events(expected_raw)
        .into_iter()
        .map(|e| e.seq_id)
        .filter(|s| *s > seq_a)
        .collect();
    assert!(!expected_seqs.is_empty());

    // Reconnect with Last-Event-ID and verify zero gaps & zero duplicates.
    let resp2 = h
        .client
        .get(format!(
            "{}/v1/telemetry/stream?job_id={job_id}",
            h.base_url
        ))
        .header("Last-Event-ID", seq_a.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), reqwest::StatusCode::OK);
    let mut sse2 = SseReader::new(resp2.bytes_stream());
    let snap2 = sse2.next_frame(Duration::from_secs(5)).await.unwrap();
    assert_eq!(snap2.event, "snapshot");

    let mut replayed_seqs = Vec::new();
    while replayed_seqs.len() < expected_seqs.len() {
        let frame = sse2
            .next_frame(Duration::from_secs(5))
            .await
            .expect("expected replayed telemetry event");
        assert_eq!(frame.event, "telemetry");
        replayed_seqs.push(frame.id.expect("replayed event id"));
    }
    assert_eq!(replayed_seqs, expected_seqs);

    h.shutdown(vec![jkey]).await;
}

#[tokio::test]
async fn postgres_archiver_and_replay_pagination() {
    let mut h = TestHarness::start(false).await;
    let worker_id = Uuid::now_v7();
    h.register_core(worker_id, CapabilityClass::FastExtract, 1)
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Postgres archiver verification".to_owned(),
        global_budget: GlobalBudget {
            max_tokens: 10_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        initial_context: BTreeMap::new(),
        nodes: vec![TaskNode {
            id: "only".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "do work".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["only.out".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/jobs", h.base_url))
            .json(&dag)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );
    let f: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut arts = BTreeMap::new();
    arts.insert("only.out".to_owned(), json!("done"));
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&WorkerExecutionResult {
                job_id,
                task_id: "only".to_owned(),
                worker_id,
                attempt: f.attempt,
                usage: TokenUsage {
                    prompt_tokens: 100,
                    cached_tokens: 25,
                    completion_tokens: 20,
                    latency_ms: 8,
                },
                outcome: WorkerOutcome::FinalOutput { artifacts: arts },
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
    h.state.telemetry.flush().await;

    let jkey = job_events(job_id);
    let redis_raw: RedisValue = redis::cmd("XRANGE")
        .arg(&jkey)
        .arg("-")
        .arg("+")
        .query_async(&mut h.redis)
        .await
        .unwrap();
    let expected_events = parse_stream_events(redis_raw);
    assert!(!expected_events.is_empty());

    let deadline = Instant::now() + Duration::from_secs(10);
    let archived = loop {
        let body: Value = h
            .client
            .get(format!(
                "{}/v1/jobs/{job_id}/events?after_seq=0&limit=500",
                h.base_url
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let arr = body["events"].as_array().unwrap().clone();
        if arr.len() >= expected_events.len() {
            break arr;
        }
        assert!(
            Instant::now() < deadline,
            "archiver did not persist all events: got {}/{}",
            arr.len(),
            expected_events.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    assert_eq!(archived.len(), expected_events.len());
    let first_seq = archived[0]["seq_id"].as_u64().unwrap();
    let pg_row = sqlx::query(
        "SELECT trace_id, category, event_type FROM silicore_telemetry_events WHERE job_id = $1 AND seq_id = $2",
    )
    .bind(job_id)
    .bind(first_seq as i64)
    .fetch_one(&h.pg)
    .await
    .unwrap();
    assert_eq!(
        pg_row.try_get::<String, _>("trace_id").unwrap(),
        expected_events[0].trace_id
    );

    let page: Value = h
        .client
        .get(format!(
            "{}/v1/jobs/{job_id}/events?after_seq={first_seq}&limit=2",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let page_events = page["events"].as_array().unwrap();
    assert!(!page_events.is_empty() && page_events.len() <= 2);
    for ev in page_events {
        assert!(ev["seq_id"].as_u64().unwrap() > first_seq);
    }

    h.shutdown(vec![jkey]).await;
}

#[tokio::test]
async fn prometheus_metrics_exposes_all_7_rfc004_metrics() {
    let h = TestHarness::start(false).await;
    let worker_id = Uuid::now_v7();
    h.register_core(worker_id, CapabilityClass::FastExtract, 2)
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Prometheus scrape test".to_owned(),
        global_budget: GlobalBudget {
            max_tokens: 10_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        initial_context: BTreeMap::new(),
        nodes: vec![TaskNode {
            id: "m1".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "metrics".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["m.out".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/jobs", h.base_url))
            .json(&dag)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );
    let f: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{worker_id}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut arts = BTreeMap::new();
    arts.insert("m.out".to_owned(), json!("ok"));
    assert_eq!(
        h.client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&WorkerExecutionResult {
                job_id,
                task_id: "m1".to_owned(),
                worker_id,
                attempt: f.attempt,
                usage: TokenUsage {
                    prompt_tokens: 200,
                    cached_tokens: 100,
                    completion_tokens: 20,
                    latency_ms: 5,
                },
                outcome: WorkerOutcome::FinalOutput { artifacts: arts },
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    let resp = h
        .client
        .get(format!("{}/metrics", h.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(ct.contains("text/plain"), "unexpected content-type: {ct}");
    let body = resp.text().await.unwrap();
    assert!(!body.contains("NaN"), "metrics contained NaN: {body}");
    assert!(!body.contains("inf"), "metrics contained inf: {body}");

    for expected in [
        "silicore_sched_overhead_ratio",
        "silicore_core_utilization_ratio{capability=\"fast_extract\"}",
        "silicore_smt_io_hiding_ratio",
        "silicore_prompt_cache_hit_ratio 0.500000",
        "silicore_l3_hit_ratio",
        "silicore_cas_conflict_rate",
        "silicore_routing_tokens_total 0",
        "silicore_telemetry_dropped_total",
    ] {
        assert!(
            body.contains(expected),
            "missing metric line {expected:?} in:\n{body}"
        );
    }

    h.shutdown(vec![job_events(job_id)]).await;
}
