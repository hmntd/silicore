use std::collections::BTreeMap;
use std::env;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use redis::AsyncCommands;
use serde_json::{Map, Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, RetryPolicy, TaskDag, TaskNode, TaskState};
use silicore_kernel::build_router;
use silicore_kernel::mcp::{McpRegistry, McpServerSummary};
use silicore_kernel::scheduler::{spawn_background_tasks, sweep_suspended_io_timeouts_once};
use silicore_kernel::state::{AppState, KernelConfig, now_ms};
use silicore_kernel::worker::{
    CorePricing, CoreRegistration, McpToolCall, SupportedFeatures, TokenUsage,
    WorkerExecutionResult, WorkerOutcome,
};
use silicore_mcp::{
    BusDefaults, CircuitBreakerConfig, McpBusConfig, McpServerConfig, McpTransport,
    PeripheralLimits, PeripheralState, ToolPolicy,
};
use silicore_mem::{
    IO_DEADLINES_KEY, L1Frame, ToolResultStatus, continuation_frame, io_pending, io_results,
    l3_artifact, mcp_rate_limit, mcp_server_state, mcp_server_tools, task_state,
};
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

fn make_stdio_config(
    bus_defaults: BusDefaults,
    server_id: &str,
    args: Vec<String>,
    max_response_bytes: usize,
    tool_policies: BTreeMap<String, ToolPolicy>,
) -> McpBusConfig {
    McpBusConfig {
        bus_defaults,
        servers: vec![McpServerConfig {
            server_id: server_id.to_owned(),
            transport: McpTransport::Stdio {
                command: mock_mcp_bin().to_string_lossy().into_owned(),
                args,
                env_allowlist: vec![],
                env_secret_refs: BTreeMap::new(),
                working_dir: None,
                shutdown_grace_ms: 1500,
            },
            limits: PeripheralLimits {
                max_concurrent_calls: 16,
                requests_per_second: 100.0,
                burst: 100.0,
                default_timeout_ms: 5000,
                max_response_bytes,
            },
            circuit_breaker: CircuitBreakerConfig {
                failure_threshold: 5,
                window_ms: 30_000,
                cooldown_ms: 1000,
            },
            tool_policies,
        }],
    }
}

fn usage() -> TokenUsage {
    TokenUsage {
        prompt_tokens: 100,
        cached_tokens: 0,
        completion_tokens: 25,
        latency_ms: 10,
    }
}

fn assistant_msg(label: &str) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("role".to_owned(), json!("assistant"));
    m.insert("content".to_owned(), json!(label));
    m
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

        let _: () = redis::cmd("DEL")
            .arg(silicore_mem::RETRY_QUEUE_KEY)
            .arg(silicore_mem::ACTIVE_JOBS_KEY)
            .arg(IO_DEADLINES_KEY)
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

    async fn wait_server_ready(&self, server_id: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let servers: Vec<McpServerSummary> = self
                .client
                .get(format!("{}/v1/mcp/servers", self.base_url))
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
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for MCP server {server_id} READY"
            );
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    async fn register_core(&self, worker_id: Uuid, capability: CapabilityClass, threads: u16) {
        let reg = CoreRegistration {
            worker_id,
            capability,
            provider: "test".to_owned(),
            model_id: format!("test-{}", capability.as_str()),
            max_concurrent_threads: threads,
            max_l1_tokens: 32_768,
            reserved_output_tokens: 4_096,
            pricing: CorePricing {
                input_usd_per_1m: 0.25,
                cached_input_usd_per_1m: 0.05,
                output_usd_per_1m: 1.0,
            },
            supported_features: SupportedFeatures {
                strict_json_schema: true,
                tool_calling: true,
                prompt_caching: true,
            },
        };
        let resp = self
            .client
            .post(format!("{}/v1/cores/register", self.base_url))
            .json(&reg)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    }

    async fn next_frame(&self, worker_id: Uuid, timeout_ms: u64) -> L1Frame {
        let resp = self
            .client
            .get(format!(
                "{}/v1/cores/{worker_id}/next?timeout_ms={timeout_ms}",
                self.base_url
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        resp.json().await.unwrap()
    }

    async fn submit_result(&self, res: &WorkerExecutionResult) -> Value {
        let resp = self
            .client
            .post(format!("{}/v1/tasks/result", self.base_url))
            .json(res)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        resp.json().await.unwrap()
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        self.server_task.abort();
        for h in self.bg_tasks {
            let _ = h.await;
        }
        self.state.io_barrier.cancel_all();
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
        let _: () = redis::cmd("DEL")
            .arg(IO_DEADLINES_KEY)
            .query_async(&mut redis)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn flagship_smt_io_hiding_runs_compute_on_same_single_core_while_suspended() {
    let cfg = make_stdio_config(
        BusDefaults::default(),
        "mock",
        vec![],
        16_384,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::FastExtract, 1)
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "SMT I/O hiding proof".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![
            TaskNode {
                id: "task_io".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 120,
                depends_on: vec![],
                instruction: "Call slow echo tool".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["io.out".to_owned()],
                mcp_permissions: vec!["mock:echo".to_owned()],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "task_compute".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: "Pure compute task".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["compute.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
        ],
    };

    let submit = h
        .client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();
    assert_eq!(submit.status(), reqwest::StatusCode::ACCEPTED);

    let t0 = Instant::now();

    // 1. Single core pulls task_io first (priority 120 > 100).
    let f_io = h.next_frame(core_id, 3000).await;
    assert_eq!(f_io.task_id, "task_io");
    assert_eq!(f_io.attempt, 1);

    let mut args = Map::new();
    args.insert("text".to_owned(), json!("slow-echo-payload"));
    args.insert("delay_ms".to_owned(), json!(1500));
    let suspend_body = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "task_io".to_owned(),
            worker_id: core_id,
            attempt: f_io.attempt,
            usage: usage(),
            outcome: WorkerOutcome::McpToolCall {
                assistant_message: assistant_msg("calling slow echo"),
                tool_calls: vec![McpToolCall {
                    call_id: "call_slow_1".to_owned(),
                    server: "mock".to_owned(),
                    tool: "echo".to_owned(),
                    arguments: args,
                }],
            },
        })
        .await;
    let suspend_elapsed = t0.elapsed();
    assert_eq!(suspend_body["status"], "SUSPENDED_IO");
    assert_eq!(suspend_body["round"], 1);
    assert_eq!(suspend_body["pending_calls"], 1);

    // 2. Exact SAME single core pulls task_compute immediately while task_io is SUSPENDED_IO!
    let f_compute = h.next_frame(core_id, 2000).await;
    assert_eq!(f_compute.task_id, "task_compute");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut compute_art = BTreeMap::new();
    compute_art.insert("compute.out".to_owned(), json!("done-while-io-suspended"));
    let compute_done = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "task_compute".to_owned(),
            worker_id: core_id,
            attempt: f_compute.attempt,
            usage: usage(),
            outcome: WorkerOutcome::FinalOutput {
                artifacts: compute_art,
            },
        })
        .await;
    let compute_done_elapsed = t0.elapsed();
    assert_eq!(compute_done["status"], "COMPLETED");

    // Verify task_io is STRICTLY still in SUSPENDED_IO when task_compute finished.
    let mut redis = h.state.redis.clone();
    let io_state_mid: String = redis
        .hget(task_state(job_id, "task_io"), "state")
        .await
        .unwrap();
    assert_eq!(io_state_mid, TaskState::SuspendedIo.as_str());

    // 3. Wait for task_io to resume on the same core with attempt PRESERVED (== 1).
    let f_io_resume = h.next_frame(core_id, 5000).await;
    let io_resume_elapsed = t0.elapsed();
    assert_eq!(f_io_resume.task_id, "task_io");
    assert_eq!(f_io_resume.attempt, 1);
    assert_eq!(f_io_resume.continuation.len(), 1);
    assert_eq!(f_io_resume.continuation[0].tool_results.len(), 1);
    assert_eq!(
        f_io_resume.continuation[0].tool_results[0].status,
        ToolResultStatus::Ok
    );
    assert_eq!(
        f_io_resume.continuation[0].tool_results[0].content[0]["text"],
        "slow-echo-payload"
    );

    let mut io_art = BTreeMap::new();
    io_art.insert("io.out".to_owned(), json!("io-finished"));
    let io_done = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "task_io".to_owned(),
            worker_id: core_id,
            attempt: f_io_resume.attempt,
            usage: usage(),
            outcome: WorkerOutcome::FinalOutput { artifacts: io_art },
        })
        .await;
    assert_eq!(io_done["status"], "COMPLETED");

    println!(
        "SMT_IO_HIDING_TIMING: task_io_suspended_ms={} task_compute_completed_ms={} task_io_resumed_ms={}",
        suspend_elapsed.as_millis(),
        compute_done_elapsed.as_millis(),
        io_resume_elapsed.as_millis()
    );
    assert!(compute_done_elapsed < io_resume_elapsed);

    // 4. Verify terminal Redis cleanup removed cont:* and io:*.
    let cont_exists: bool = redis
        .exists(continuation_frame(job_id, "task_io"))
        .await
        .unwrap();
    let pend_exists: bool = redis.exists(io_pending(job_id, "task_io")).await.unwrap();
    let res_exists: bool = redis.exists(io_results(job_id, "task_io")).await.unwrap();
    assert!(!cont_exists && !pend_exists && !res_exists);

    h.shutdown().await;
}

#[tokio::test]
async fn boosted_priority_resumption_outranks_lower_priority_ready_task() {
    let cfg = make_stdio_config(
        BusDefaults::default(),
        "mock",
        vec![],
        16_384,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::FastExtract, 1)
        .await;

    // Submit task_a (priority 100 -> boosted to 116 on resume).
    let job_a = Uuid::now_v7();
    let dag_a = TaskDag {
        job_id: job_a,
        goal: "Resume boost target".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "task_a".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "Suspend then resume".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["a.out".to_owned()],
            mcp_permissions: vec!["mock:echo".to_owned()],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    assert_eq!(
        h.client
            .post(format!("{}/v1/jobs", h.base_url))
            .json(&dag_a)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::ACCEPTED
    );

    let f_a = h.next_frame(core_id, 3000).await;
    assert_eq!(f_a.task_id, "task_a");

    let mut args = Map::new();
    args.insert("text".to_owned(), json!("boost-me"));
    args.insert("delay_ms".to_owned(), json!(250));
    h.submit_result(&WorkerExecutionResult {
        job_id: job_a,
        task_id: "task_a".to_owned(),
        worker_id: core_id,
        attempt: f_a.attempt,
        usage: usage(),
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: assistant_msg("echo"),
            tool_calls: vec![McpToolCall {
                call_id: "c1".to_owned(),
                server: "mock".to_owned(),
                tool: "echo".to_owned(),
                arguments: args,
            }],
        },
    })
    .await;

    // Occupy the single core with a blocker task while task_a finishes I/O and re-enters runq.
    let job_blk = Uuid::now_v7();
    let dag_blk = TaskDag {
        job_id: job_blk,
        goal: "Blocker".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "blocker".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 105,
            depends_on: vec![],
            instruction: "Hold core".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["blk.out".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag_blk)
        .send()
        .await
        .unwrap();
    let f_blk = h.next_frame(core_id, 3000).await;
    assert_eq!(f_blk.task_id, "blocker");

    // Wait for task_a to finish its 250ms echo and re-enter READY with boosted priority 116.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let st: String = h
            .state
            .redis
            .clone()
            .hget(task_state(job_a, "task_a"), "state")
            .await
            .unwrap();
        if st == TaskState::Ready.as_str() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "task_a never became READY"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Queue competing task_b with priority 110 (higher than 100 base, lower than 116 boosted!).
    let job_b = Uuid::now_v7();
    let dag_b = TaskDag {
        job_id: job_b,
        goal: "Competitor".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "task_b".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 110,
            depends_on: vec![],
            instruction: "Compete at priority 110".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["b.out".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag_b)
        .send()
        .await
        .unwrap();

    // Release blocker -> task_a (boosted 116) MUST dispatch BEFORE task_b (110).
    let mut blk_art = BTreeMap::new();
    blk_art.insert("blk.out".to_owned(), json!("done"));
    h.submit_result(&WorkerExecutionResult {
        job_id: job_blk,
        task_id: "blocker".to_owned(),
        worker_id: core_id,
        attempt: f_blk.attempt,
        usage: usage(),
        outcome: WorkerOutcome::FinalOutput { artifacts: blk_art },
    })
    .await;

    let next1 = h.next_frame(core_id, 3000).await;
    assert_eq!(
        next1.task_id, "task_a",
        "boosted task_a (116) must outrank task_b (110)"
    );

    h.shutdown().await;
}

#[tokio::test]
async fn parallel_fanout_fanin_preserves_order_and_surfaces_partial_app_error() {
    let cfg = make_stdio_config(
        BusDefaults::default(),
        "mock",
        vec![],
        16_384,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::McpIo, 2).await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Parallel fanout with partial error".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "fan".to_owned(),
            capability: CapabilityClass::McpIo,
            priority: 100,
            depends_on: vec![],
            instruction: "Issue parallel tool calls".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["fan.out".to_owned()],
            mcp_permissions: vec!["mock:echo".to_owned()],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();

    let f = h.next_frame(core_id, 3000).await;
    let start = Instant::now();

    let mut args_ok = Map::new();
    args_ok.insert("text".to_owned(), json!("ok-val"));
    args_ok.insert("delay_ms".to_owned(), json!(300));
    let mut args_bad = Map::new();
    args_bad.insert("text".to_owned(), json!(999));

    let resp = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "fan".to_owned(),
            worker_id: core_id,
            attempt: f.attempt,
            usage: usage(),
            outcome: WorkerOutcome::McpToolCall {
                assistant_message: assistant_msg("parallel calls"),
                tool_calls: vec![
                    McpToolCall {
                        call_id: "call_ok".to_owned(),
                        server: "mock".to_owned(),
                        tool: "echo".to_owned(),
                        arguments: args_ok,
                    },
                    McpToolCall {
                        call_id: "call_bad".to_owned(),
                        server: "mock".to_owned(),
                        tool: "echo".to_owned(),
                        arguments: args_bad,
                    },
                ],
            },
        })
        .await;
    assert_eq!(resp["status"], "SUSPENDED_IO");
    assert_eq!(resp["pending_calls"], 2);

    let resumed = h.next_frame(core_id, 3000).await;
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(1000),
        "expected parallel barrier ~300ms, got {elapsed:?}"
    );
    let results = &resumed.continuation[0].tool_results;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].call_id, "call_ok");
    assert_eq!(results[0].status, ToolResultStatus::Ok);
    assert_eq!(results[1].call_id, "call_bad");
    assert_eq!(results[1].status, ToolResultStatus::Error);
    assert_eq!(
        results[1].error_code.as_deref(),
        Some("ERR_MCP_SCHEMA_INVALID")
    );

    let mut out = BTreeMap::new();
    out.insert("fan.out".to_owned(), json!("adapted"));
    let done = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "fan".to_owned(),
            worker_id: core_id,
            attempt: resumed.attempt,
            usage: usage(),
            outcome: WorkerOutcome::FinalOutput { artifacts: out },
        })
        .await;
    assert_eq!(done["status"], "COMPLETED");

    h.shutdown().await;
}

#[tokio::test]
async fn oversized_mcp_response_spills_to_postgres_ram() {
    let cfg = make_stdio_config(
        BusDefaults {
            max_io_rounds: 8,
            spill_preview_bytes: 1024,
        },
        "mock",
        vec!["--oversized-bytes".to_owned(), "70000".to_owned()],
        4096,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::McpIo, 1).await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Spill oversized MCP response".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "big_read".to_owned(),
            capability: CapabilityClass::McpIo,
            priority: 100,
            depends_on: vec![],
            instruction: "Read oversized blob".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["blob.out".to_owned()],
            mcp_permissions: vec!["mock:read_blob".to_owned()],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy::default(),
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();

    let f = h.next_frame(core_id, 3000).await;
    h.submit_result(&WorkerExecutionResult {
        job_id,
        task_id: "big_read".to_owned(),
        worker_id: core_id,
        attempt: f.attempt,
        usage: usage(),
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: assistant_msg("read_blob"),
            tool_calls: vec![McpToolCall {
                call_id: "Call/01A".to_owned(),
                server: "mock".to_owned(),
                tool: "read_blob".to_owned(),
                arguments: Map::new(),
            }],
        },
    })
    .await;

    let resumed = h.next_frame(core_id, 5000).await;
    let env = &resumed.continuation[0].tool_results[0];
    assert!(env.truncated);
    let spill_key = env.spill_key.as_deref().expect("spill_key present");
    assert!(spill_key.starts_with("sys.mcp_spill."));
    assert_eq!(spill_key, "sys.mcp_spill.big_read.call_01a");

    let inline_text = env.content.as_str().expect("preview string");
    assert!(
        inline_text.len() < 1200,
        "preview should be bounded near 1024 bytes, got {}",
        inline_text.len()
    );
    assert!(inline_text.contains("SILICORE_MCP_SPILLED"));

    let mut redis = h.state.redis.clone();
    let tier: String = redis
        .hget(l3_artifact(job_id, spill_key), "tier")
        .await
        .unwrap();
    assert_eq!(tier, "RAM");

    let (pg_len,): (i32,) = sqlx::query_as(
        "SELECT length(payload) FROM silicore_artifacts WHERE job_id = $1 AND artifact_key = $2",
    )
    .bind(job_id)
    .bind(spill_key)
    .fetch_one(&h.state.pg)
    .await
    .unwrap();
    assert!(
        pg_len >= 70_000,
        "expected >= 70000 bytes in Postgres, got {pg_len}"
    );

    h.shutdown().await;
}

#[tokio::test]
async fn max_io_rounds_guard_cleans_cont_retries_and_escalates_capability() {
    let cfg = make_stdio_config(
        BusDefaults {
            max_io_rounds: 2,
            spill_preview_bytes: 4096,
        },
        "mock",
        vec![],
        16_384,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let w_fast = Uuid::now_v7();
    let w_reason = Uuid::now_v7();
    h.register_core(w_fast, CapabilityClass::FastExtract, 1)
        .await;
    h.register_core(w_reason, CapabilityClass::Reasoning, 1)
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Test max_io_rounds escalation".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "loopy".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "Loop MCP calls".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["loop.out".to_owned()],
            mcp_permissions: vec!["mock:echo".to_owned()],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy {
                max_attempts: 3,
                backoff_ms: 50,
                escalate_capability: Some(CapabilityClass::Reasoning),
            },
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();

    // Exhaust attempts 1 and 2 on fast_extract by exceeding max_io_rounds=2.
    for expected_attempt in 1..=2u32 {
        let mut cur_frame = h.next_frame(w_fast, 5000).await;
        assert_eq!(cur_frame.attempt, expected_attempt);

        for round in 1..=2u8 {
            let mut args = Map::new();
            args.insert(
                "text".to_owned(),
                json!(format!("a{expected_attempt}-r{round}")),
            );
            let body = h
                .submit_result(&WorkerExecutionResult {
                    job_id,
                    task_id: "loopy".to_owned(),
                    worker_id: w_fast,
                    attempt: cur_frame.attempt,
                    usage: usage(),
                    outcome: WorkerOutcome::McpToolCall {
                        assistant_message: assistant_msg("loop"),
                        tool_calls: vec![McpToolCall {
                            call_id: format!("c-{expected_attempt}-{round}"),
                            server: "mock".to_owned(),
                            tool: "echo".to_owned(),
                            arguments: args,
                        }],
                    },
                })
                .await;
            assert_eq!(body["status"], "SUSPENDED_IO");
            cur_frame = h.next_frame(w_fast, 5000).await;
            assert_eq!(cur_frame.attempt, expected_attempt);
        }

        // 3rd call hits max_io_rounds guard -> RETRY_WAIT with ERR_MAX_IO_ROUNDS_EXCEEDED.
        let mut args = Map::new();
        args.insert("text".to_owned(), json!("too-many"));
        let exceeded = h
            .submit_result(&WorkerExecutionResult {
                job_id,
                task_id: "loopy".to_owned(),
                worker_id: w_fast,
                attempt: cur_frame.attempt,
                usage: usage(),
                outcome: WorkerOutcome::McpToolCall {
                    assistant_message: assistant_msg("too-many"),
                    tool_calls: vec![McpToolCall {
                        call_id: format!("c-{expected_attempt}-3"),
                        server: "mock".to_owned(),
                        tool: "echo".to_owned(),
                        arguments: args,
                    }],
                },
            })
            .await;
        assert_eq!(exceeded["status"], "RETRY_WAIT");
        assert_eq!(exceeded["error_code"], "ERR_MAX_IO_ROUNDS_EXCEEDED");

        let cont_exists: bool = h
            .state
            .redis
            .clone()
            .exists(continuation_frame(job_id, "loopy"))
            .await
            .unwrap();
        assert!(
            !cont_exists,
            "cont frame must be cleaned up on max_io_rounds retry"
        );
    }

    // Attempt 3 MUST escalate onto the reasoning pool and complete cleanly.
    let f_escalated = h.next_frame(w_reason, 5000).await;
    assert_eq!(f_escalated.task_id, "loopy");
    assert_eq!(f_escalated.attempt, 3);
    assert!(f_escalated.continuation.is_empty());

    let mut out = BTreeMap::new();
    out.insert("loop.out".to_owned(), json!("escalated-done"));
    let done = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "loopy".to_owned(),
            worker_id: w_reason,
            attempt: f_escalated.attempt,
            usage: usage(),
            outcome: WorkerOutcome::FinalOutput { artifacts: out },
        })
        .await;
    assert_eq!(done["status"], "COMPLETED");

    h.shutdown().await;
}

#[tokio::test]
async fn infrastructure_fault_aborts_batch_cleans_io_and_retries_after_restart() {
    let marker = env::temp_dir().join(format!("silicore-crash-once-{}", Uuid::now_v7()));
    let _ = std::fs::remove_file(&marker);

    let cfg = make_stdio_config(
        BusDefaults::default(),
        "mock",
        vec![
            "--crash-mid-call".to_owned(),
            "--crash-after".to_owned(),
            "1".to_owned(),
            "--crash-once-file".to_owned(),
            marker.to_string_lossy().into_owned(),
        ],
        16_384,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::McpIo, 1).await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Infra fault abort & retry".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "flaky".to_owned(),
            capability: CapabilityClass::McpIo,
            priority: 100,
            depends_on: vec![],
            instruction: "Call crashing peripheral".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["flaky.out".to_owned()],
            mcp_permissions: vec!["mock:echo".to_owned()],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy {
                max_attempts: 2,
                backoff_ms: 100,
                escalate_capability: None,
            },
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();

    // Attempt 1 crashes mid-call -> aborts SUSPENDED_IO -> RETRY_WAIT with no orphan io:* keys.
    let f1 = h.next_frame(core_id, 3000).await;
    assert_eq!(f1.attempt, 1);
    let mut args = Map::new();
    args.insert("text".to_owned(), json!("trigger-crash"));
    h.submit_result(&WorkerExecutionResult {
        job_id,
        task_id: "flaky".to_owned(),
        worker_id: core_id,
        attempt: f1.attempt,
        usage: usage(),
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: assistant_msg("try1"),
            tool_calls: vec![McpToolCall {
                call_id: "c1".to_owned(),
                server: "mock".to_owned(),
                tool: "echo".to_owned(),
                arguments: args.clone(),
            }],
        },
    })
    .await;

    // Wait for supervisor restart & task retry attempt 2.
    let f2 = h.next_frame(core_id, 5000).await;
    assert_eq!(f2.attempt, 2);
    assert!(f2.continuation.is_empty());

    let mut redis = h.state.redis.clone();
    let pend_exists: bool = redis.exists(io_pending(job_id, "flaky")).await.unwrap();
    let res_exists: bool = redis.exists(io_results(job_id, "flaky")).await.unwrap();
    assert!(!pend_exists && !res_exists);

    // Wait for peripheral to finish restarting to READY (or DEGRADED) before attempt 2 call.
    tokio::time::sleep(Duration::from_millis(450)).await;
    let body2 = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "flaky".to_owned(),
            worker_id: core_id,
            attempt: f2.attempt,
            usage: usage(),
            outcome: WorkerOutcome::McpToolCall {
                assistant_message: assistant_msg("try2"),
                tool_calls: vec![McpToolCall {
                    call_id: "c2".to_owned(),
                    server: "mock".to_owned(),
                    tool: "echo".to_owned(),
                    arguments: args,
                }],
            },
        })
        .await;
    assert_eq!(body2["status"], "SUSPENDED_IO");

    let f2_resume = h.next_frame(core_id, 5000).await;
    assert_eq!(f2_resume.attempt, 2);
    assert_eq!(
        f2_resume.continuation[0].tool_results[0].status,
        ToolResultStatus::Ok
    );

    let mut out = BTreeMap::new();
    out.insert("flaky.out".to_owned(), json!("recovered"));
    let done = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "flaky".to_owned(),
            worker_id: core_id,
            attempt: f2_resume.attempt,
            usage: usage(),
            outcome: WorkerOutcome::FinalOutput { artifacts: out },
        })
        .await;
    assert_eq!(done["status"], "COMPLETED");

    let _ = std::fs::remove_file(&marker);
    h.shutdown().await;
}

#[tokio::test]
async fn suspended_io_timeout_sweeper_reclaims_and_cleans_up() {
    let cfg = make_stdio_config(
        BusDefaults::default(),
        "mock",
        vec![],
        16_384,
        BTreeMap::new(),
    );
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::McpIo, 1).await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "SUSPENDED_IO timeout sweep".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "slow".to_owned(),
            capability: CapabilityClass::McpIo,
            priority: 100,
            depends_on: vec![],
            instruction: "Exceed timeout_ms".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["slow.out".to_owned()],
            mcp_permissions: vec!["mock:echo".to_owned()],
            timeout_ms: 600,
            retry_policy: RetryPolicy {
                max_attempts: 1,
                backoff_ms: 50,
                escalate_capability: None,
            },
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();

    let f = h.next_frame(core_id, 3000).await;
    let mut args = Map::new();
    args.insert("text".to_owned(), json!("never"));
    args.insert("delay_ms".to_owned(), json!(3000));
    h.submit_result(&WorkerExecutionResult {
        job_id,
        task_id: "slow".to_owned(),
        worker_id: core_id,
        attempt: f.attempt,
        usage: usage(),
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: assistant_msg("slow"),
            tool_calls: vec![McpToolCall {
                call_id: "c_slow".to_owned(),
                server: "mock".to_owned(),
                tool: "echo".to_owned(),
                arguments: args,
            }],
        },
    })
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_millis(2500);
    let mut redis = h.state.redis.clone();
    loop {
        let st: String = redis
            .hget(task_state(job_id, "slow"), "state")
            .await
            .unwrap();
        if st == TaskState::Failed.as_str() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected FAILED within 2.5s, got {st}"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let last_error: String = redis
        .hget(task_state(job_id, "slow"), "last_error")
        .await
        .unwrap();
    assert!(
        last_error.contains("ERR_MCP_IO_TIMEOUT"),
        "expected ERR_MCP_IO_TIMEOUT, got {last_error:?}"
    );
    let cont_exists: bool = redis
        .exists(continuation_frame(job_id, "slow"))
        .await
        .unwrap();
    let pend_exists: bool = redis.exists(io_pending(job_id, "slow")).await.unwrap();
    let res_exists: bool = redis.exists(io_results(job_id, "slow")).await.unwrap();
    let dl_score: Option<f64> = redis
        .zscore(IO_DEADLINES_KEY, format!("{job_id}:slow"))
        .await
        .unwrap();
    assert!(!cont_exists && !pend_exists && !res_exists && dl_score.is_none());

    // Also verify `sweep_suspended_io_timeouts_once` directly reclaims an expired entry.
    let job2 = Uuid::now_v7();
    let dag2 = TaskDag {
        job_id: job2,
        goal: "Direct sweeper test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "direct_slow".to_owned(),
            capability: CapabilityClass::McpIo,
            priority: 100,
            depends_on: vec![],
            instruction: "Direct sweeper".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["d.out".to_owned()],
            mcp_permissions: vec!["mock:echo".to_owned()],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy {
                max_attempts: 1,
                backoff_ms: 50,
                escalate_capability: None,
            },
        }],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag2)
        .send()
        .await
        .unwrap();
    let f2 = h.next_frame(core_id, 3000).await;
    let mut args2 = Map::new();
    args2.insert("text".to_owned(), json!("slow2"));
    args2.insert("delay_ms".to_owned(), json!(4000));
    h.submit_result(&WorkerExecutionResult {
        job_id: job2,
        task_id: "direct_slow".to_owned(),
        worker_id: core_id,
        attempt: f2.attempt,
        usage: usage(),
        outcome: WorkerOutcome::McpToolCall {
            assistant_message: assistant_msg("direct"),
            tool_calls: vec![McpToolCall {
                call_id: "cd".to_owned(),
                server: "mock".to_owned(),
                tool: "echo".to_owned(),
                arguments: args2,
            }],
        },
    })
    .await;
    let _: () = redis
        .zadd(
            IO_DEADLINES_KEY,
            format!("{job2}:direct_slow"),
            now_ms().saturating_sub(10) as f64,
        )
        .await
        .unwrap();
    let reclaimed = sweep_suspended_io_timeouts_once(&h.state).await.unwrap();
    assert_eq!(reclaimed, 1);
    let st2: String = redis
        .hget(task_state(job2, "direct_slow"), "state")
        .await
        .unwrap();
    assert_eq!(st2, TaskState::Failed.as_str());

    h.shutdown().await;
}

#[tokio::test]
async fn unauthorized_tool_precheck_fails_immediately_and_cascades_cancel() {
    let mut policies = BTreeMap::new();
    policies.insert(
        "destructive_wipe".to_owned(),
        ToolPolicy {
            requires_explicit_grant: true,
            timeout_ms: None,
        },
    );
    let cfg = make_stdio_config(BusDefaults::default(), "mock", vec![], 16_384, policies);
    let h = TestHarness::start(cfg).await;
    h.wait_server_ready("mock").await;

    let core_id = Uuid::now_v7();
    h.register_core(core_id, CapabilityClass::McpIo, 1).await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Unauthorized precheck".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![
            TaskNode {
                id: "parent".to_owned(),
                capability: CapabilityClass::McpIo,
                priority: 100,
                depends_on: vec![],
                instruction: "Try forbidden tool".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["p.out".to_owned()],
                mcp_permissions: vec!["mock:*".to_owned()],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "child".to_owned(),
                capability: CapabilityClass::McpIo,
                priority: 100,
                depends_on: vec!["parent".to_owned()],
                instruction: "Should cancel".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["c.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
        ],
    };
    h.client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();

    let f = h.next_frame(core_id, 3000).await;
    let mut args = Map::new();
    args.insert("target".to_owned(), json!("prod"));
    let body = h
        .submit_result(&WorkerExecutionResult {
            job_id,
            task_id: "parent".to_owned(),
            worker_id: core_id,
            attempt: f.attempt,
            usage: usage(),
            outcome: WorkerOutcome::McpToolCall {
                assistant_message: assistant_msg("nope"),
                tool_calls: vec![McpToolCall {
                    call_id: "bad_perm".to_owned(),
                    server: "mock".to_owned(),
                    tool: "destructive_wipe".to_owned(),
                    arguments: args,
                }],
            },
        })
        .await;
    assert_eq!(body["status"], "FAILED");
    assert_eq!(body["error_code"], "ERR_MCP_PERMISSION_DENIED");

    let mut redis = h.state.redis.clone();
    let p_state: String = redis
        .hget(task_state(job_id, "parent"), "state")
        .await
        .unwrap();
    let c_state: String = redis
        .hget(task_state(job_id, "child"), "state")
        .await
        .unwrap();
    let cont_exists: bool = redis
        .exists(continuation_frame(job_id, "parent"))
        .await
        .unwrap();
    assert_eq!(p_state, TaskState::Failed.as_str());
    assert_eq!(c_state, TaskState::Cancelled.as_str());
    assert!(!cont_exists);

    h.shutdown().await;
}
