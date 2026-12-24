use std::collections::BTreeMap;
use std::env;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use redis::AsyncCommands;
use serde_json::{Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, RetryPolicy, TaskDag, TaskNode};
use silicore_kernel::build_router;
use silicore_kernel::mcp::{McpRegistry, McpServerSummary};
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig};
use silicore_kernel::worker::{CorePricing, CoreRegistration, SupportedFeatures};
use silicore_mcp::{
    BusDefaults, CircuitBreakerConfig, McpBusConfig, McpServerConfig, McpTransport,
    PeripheralLimits, PeripheralState, StdioError, StdioPeripheralSupervisor, ToolPolicy,
};
use silicore_mem::{L1Frame, mcp_server_state, mcp_server_tools};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, MutexGuard, watch};
use uuid::Uuid;

fn test_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn env_mutex() -> &'static Mutex<()> {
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
            let status = cmd
                .status()
                .expect("failed to invoke cargo build for silicore-mock-mcp");
            assert!(status.success(), "building silicore-mock-mcp failed");
        }
        path
    })
}

fn make_stdio_server(
    server_id: &str,
    args: Vec<&str>,
    env_allowlist: Vec<&str>,
    env_secret_refs: BTreeMap<String, String>,
    tool_policies: BTreeMap<String, ToolPolicy>,
) -> McpServerConfig {
    McpServerConfig {
        server_id: server_id.to_owned(),
        transport: McpTransport::Stdio {
            command: mock_mcp_bin().to_string_lossy().into_owned(),
            args: args.into_iter().map(str::to_owned).collect(),
            env_allowlist: env_allowlist.into_iter().map(str::to_owned).collect(),
            env_secret_refs,
            working_dir: None,
            shutdown_grace_ms: 1500,
        },
        limits: PeripheralLimits {
            max_concurrent_calls: 16,
            requests_per_second: 50.0,
            burst: 20.0,
            default_timeout_ms: 5000,
            max_response_bytes: 16_384,
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 5,
            window_ms: 30_000,
            cooldown_ms: 15_000,
        },
        tool_policies,
    }
}

fn make_sse_server(server_id: &str) -> McpServerConfig {
    McpServerConfig {
        server_id: server_id.to_owned(),
        transport: McpTransport::Sse {
            endpoint_url: "http://127.0.0.1:9999/sse".to_owned(),
            headers_secret_ref: None,
            connect_timeout_ms: 2000,
            heartbeat_timeout_ms: 10_000,
        },
        limits: PeripheralLimits {
            max_concurrent_calls: 4,
            requests_per_second: 10.0,
            burst: 5.0,
            default_timeout_ms: 3000,
            max_response_bytes: 16_384,
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 3,
            window_ms: 30_000,
            cooldown_ms: 15_000,
        },
        tool_policies: BTreeMap::new(),
    }
}

fn is_pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let Ok(raw) = libc::pid_t::try_from(pid) else {
            return false;
        };
        // Signal 0 checks existence without delivering a signal.
        let rc = unsafe { libc::kill(raw, 0) };
        if rc == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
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
    async fn start(mcp_config: Option<McpBusConfig>) -> Self {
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
            .as_ref()
            .map(|cfg| cfg.servers.iter().map(|s| s.server_id.clone()).collect())
            .unwrap_or_default();
        for sid in &server_ids {
            let _: () = redis::cmd("DEL")
                .arg(mcp_server_state(sid))
                .arg(mcp_server_tools(sid))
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
        if let Some(cfg) = mcp_config {
            mcp.apply_config(cfg)
                .await
                .expect("valid MCP config should apply");
        }

        let state = AppState::with_mcp(redis, pg, KernelConfig::default(), mcp);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let bg_tasks = spawn_background_tasks(state.clone(), shutdown_rx);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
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

    async fn wait_server_ready(&self, server_id: &str, timeout: Duration) -> McpServerSummary {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let resp = self
                .client
                .get(format!("{}/v1/mcp/servers", self.base_url))
                .send()
                .await
                .expect("GET /v1/mcp/servers");
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let servers: Vec<McpServerSummary> = resp.json().await.unwrap();
            if let Some(s) = servers.iter().find(|s| s.server_id == server_id)
                && s.status == PeripheralState::Ready
            {
                return s.clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for MCP server {server_id} to become READY; last servers={servers:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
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
                .query_async(&mut redis)
                .await
                .unwrap();
        }
    }
}

fn extract_text(result: &Value) -> &str {
    result["content"][0]["text"]
        .as_str()
        .expect("MCP tool text content")
}

#[tokio::test]
async fn boot_handshake_and_redis_cache() {
    let cfg = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![
            make_stdio_server(
                "mock",
                vec!["--emit-stderr"],
                vec![],
                BTreeMap::new(),
                BTreeMap::new(),
            ),
            make_sse_server("remote_sse_stub"),
        ],
    };
    let h = TestHarness::start(Some(cfg)).await;

    let ready = h.wait_server_ready("mock", Duration::from_secs(5)).await;
    assert_eq!(ready.transport_type, "stdio");
    assert_eq!(ready.status, PeripheralState::Ready);
    assert!(ready.cached_tool_count >= 3);
    assert!(ready.last_probe_ms > 0);

    let servers: Vec<McpServerSummary> = h
        .client
        .get(format!("{}/v1/mcp/servers", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sse = servers
        .iter()
        .find(|s| s.server_id == "remote_sse_stub")
        .expect("SSE stub should be registered");
    assert_eq!(sse.transport_type, "sse");
    assert!(
        matches!(
            sse.status,
            PeripheralState::Disconnected
                | PeripheralState::Initializing
                | PeripheralState::Backoff
        ),
        "unreachable SSE stub should not be READY, got {:?}",
        sse.status
    );

    let mut redis = h.state.redis.clone();
    let state_hash: BTreeMap<String, String> =
        redis.hgetall(mcp_server_state("mock")).await.unwrap();
    assert_eq!(state_hash.get("status").map(String::as_str), Some("READY"));
    assert_eq!(
        state_hash.get("transport").map(String::as_str),
        Some("stdio")
    );

    let tools_hash: BTreeMap<String, String> =
        redis.hgetall(mcp_server_tools("mock")).await.unwrap();
    assert!(tools_hash.contains_key("echo"));
    assert!(tools_hash.contains_key("inspect_env"));
    assert!(tools_hash.contains_key("destructive_wipe"));

    h.shutdown().await;
}

#[tokio::test]
async fn environment_scrubbing_and_secret_injection() {
    let _guard = env_mutex().lock().await;
    // SAFETY: Serialized with `env_mutex()` and removed before returning.
    unsafe {
        env::set_var("SILICORE_TEST_FORBIDDEN", "leak");
        env::set_var("SILICORE_TEST_ALLOWED", "ok");
        env::set_var("SILICORE_TEST_SECRET", "topsecret");
    }

    let mut secret_refs = BTreeMap::new();
    secret_refs.insert(
        "INJECTED_KEY".to_owned(),
        "env:SILICORE_TEST_SECRET".to_owned(),
    );

    let cfg = make_stdio_server(
        "scrub_test",
        vec![],
        vec!["SILICORE_TEST_ALLOWED"],
        secret_refs,
        BTreeMap::new(),
    );
    let supervisor = StdioPeripheralSupervisor::spawn(cfg, None).expect("spawn supervisor");
    assert!(
        supervisor
            .wait_for_state(PeripheralState::Ready, Duration::from_secs(5))
            .await
    );

    let check_var = |name: &'static str| {
        let sup = supervisor.clone();
        async move {
            let res = sup
                .call_tool(
                    "inspect_env",
                    json!({ "var": name }),
                    Duration::from_secs(3),
                )
                .await
                .expect("inspect_env call");
            serde_json::from_str::<Value>(extract_text(&res)).expect("JSON payload")
        }
    };

    let forbidden = check_var("SILICORE_TEST_FORBIDDEN").await;
    assert_eq!(forbidden["present"], false);
    assert!(forbidden["value"].is_null());

    let allowed = check_var("SILICORE_TEST_ALLOWED").await;
    assert_eq!(allowed["present"], true);
    assert_eq!(allowed["value"], "ok");

    let injected = check_var("INJECTED_KEY").await;
    assert_eq!(injected["present"], true);
    assert_eq!(injected["value"], "topsecret");

    supervisor.shutdown().await.unwrap();

    // SAFETY: Serialized with `env_mutex()`.
    unsafe {
        env::remove_var("SILICORE_TEST_FORBIDDEN");
        env::remove_var("SILICORE_TEST_ALLOWED");
        env::remove_var("SILICORE_TEST_SECRET");
    }
}

#[tokio::test]
async fn concurrent_jsonrpc_multiplexing_preserves_correlation() {
    let cfg = make_stdio_server("mux", vec![], vec![], BTreeMap::new(), BTreeMap::new());
    let supervisor = StdioPeripheralSupervisor::spawn(cfg, None).expect("spawn supervisor");
    assert!(
        supervisor
            .wait_for_state(PeripheralState::Ready, Duration::from_secs(5))
            .await
    );

    let cases = [
        ("msg-slowest", 160u64),
        ("msg-fast", 15),
        ("msg-mid", 90),
        ("msg-fastest", 5),
        ("msg-second", 55),
    ];

    let mut handles = Vec::new();
    for (msg, delay_ms) in cases {
        let sup = supervisor.clone();
        handles.push(tokio::spawn(async move {
            let res = sup
                .call_tool(
                    "echo",
                    json!({ "text": msg, "delay_ms": delay_ms }),
                    Duration::from_secs(5),
                )
                .await
                .expect("echo call succeeds");
            (msg, extract_text(&res).to_owned())
        }));
    }

    for h in handles {
        let (expected, actual) = h.await.unwrap();
        assert_eq!(actual, expected);
    }

    supervisor.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_supervision_fails_inflight_and_auto_restarts() {
    // Part A: kill child PID mid-call with SIGKILL.
    let cfg = make_stdio_server(
        "crash_kill",
        vec![],
        vec![],
        BTreeMap::new(),
        BTreeMap::new(),
    );
    let supervisor = StdioPeripheralSupervisor::spawn(cfg, None).expect("spawn supervisor");
    assert!(
        supervisor
            .wait_for_state(PeripheralState::Ready, Duration::from_secs(5))
            .await
    );

    let initial_pid = supervisor.child_pid().expect("child pid present");
    let sup_for_call = supervisor.clone();
    let call_handle = tokio::spawn(async move {
        sup_for_call
            .call_tool(
                "echo",
                json!({ "text": "will-fail", "delay_ms": 5000 }),
                Duration::from_secs(5),
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    #[cfg(unix)]
    unsafe {
        libc::kill(initial_pid as libc::pid_t, libc::SIGKILL);
    }

    let err = call_handle.await.unwrap().expect_err("in-flight must fail");
    assert!(
        matches!(err, StdioError::TransportBroken("ERR_MCP_TRANSPORT_BROKEN")),
        "unexpected error: {err:?}"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let restarted_pid = loop {
        if supervisor.failure_count() >= 1
            && supervisor.state() == PeripheralState::Ready
            && let Some(pid) = supervisor.child_pid()
            && pid != initial_pid
        {
            break pid;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for restart; state={:?} failures={} pid={:?}",
            supervisor.state(),
            supervisor.failure_count(),
            supervisor.child_pid()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_ne!(restarted_pid, initial_pid);
    assert!(supervisor.failure_count() >= 1);

    let after = supervisor
        .call_tool(
            "echo",
            json!({ "text": "recovered" }),
            Duration::from_secs(3),
        )
        .await
        .expect("call after restart succeeds");
    assert_eq!(extract_text(&after), "recovered");
    supervisor.shutdown().await.unwrap();

    // Part B: self-crashing binary (--crash-mid-call --crash-after 1).
    let cfg2 = make_stdio_server(
        "crash_self",
        vec!["--crash-mid-call", "--crash-after", "1"],
        vec![],
        BTreeMap::new(),
        BTreeMap::new(),
    );
    let sup2 = StdioPeripheralSupervisor::spawn(cfg2, None).expect("spawn self-crashing");
    assert!(
        sup2.wait_for_state(PeripheralState::Ready, Duration::from_secs(5))
            .await
    );
    let err2 = sup2
        .call_tool("echo", json!({ "text": "boom" }), Duration::from_secs(3))
        .await
        .expect_err("self-crash mid-call must fail");
    assert!(matches!(
        err2,
        StdioError::TransportBroken("ERR_MCP_TRANSPORT_BROKEN")
    ));
    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(sup2.failure_count() >= 1 && sup2.state() == PeripheralState::Ready) {
        assert!(
            tokio::time::Instant::now() < deadline2,
            "timed out waiting for self-crash restart; state={:?} failures={}",
            sup2.state(),
            sup2.failure_count()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(sup2.failure_count() >= 1);
    sup2.shutdown().await.unwrap();
}

#[tokio::test]
async fn l1_mmu_injects_only_allowlisted_tools_and_excludes_explicit_grant_on_wildcard() {
    let mut tool_policies = BTreeMap::new();
    tool_policies.insert(
        "destructive_wipe".to_owned(),
        ToolPolicy {
            requires_explicit_grant: true,
            timeout_ms: Some(2000),
        },
    );

    let cfg = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![make_stdio_server(
            "mock",
            vec![],
            vec![],
            BTreeMap::new(),
            tool_policies,
        )],
    };
    let h = TestHarness::start(Some(cfg)).await;
    h.wait_server_ready("mock", Duration::from_secs(5)).await;

    let worker_id = Uuid::now_v7();
    let reg = CoreRegistration {
        worker_id,
        capability: CapabilityClass::McpIo,
        provider: "test".to_owned(),
        model_id: "mock-mcp-io".to_owned(),
        max_concurrent_threads: 2,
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
    let reg_resp = h
        .client
        .post(format!("{}/v1/cores/register", h.base_url))
        .json(&reg)
        .send()
        .await
        .unwrap();
    assert_eq!(reg_resp.status(), reqwest::StatusCode::CREATED);

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Verify L1 MMU allowlisted MCP tools".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![
            TaskNode {
                id: "node_a".to_owned(),
                capability: CapabilityClass::McpIo,
                priority: 200,
                depends_on: vec![],
                instruction: "Echo only".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["a.out".to_owned()],
                mcp_permissions: vec!["mock:echo".to_owned()],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "node_b".to_owned(),
                capability: CapabilityClass::McpIo,
                priority: 100,
                depends_on: vec![],
                instruction: "Wildcard except explicit grant".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["b.out".to_owned()],
                mcp_permissions: vec!["mock:*".to_owned()],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
        ],
    };

    let submit_resp = h
        .client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();
    assert_eq!(submit_resp.status(), reqwest::StatusCode::ACCEPTED);

    let mut frames = BTreeMap::new();
    for _ in 0..2 {
        let frame: L1Frame = h
            .client
            .get(format!(
                "{}/v1/cores/{worker_id}/next?timeout_ms=3000",
                h.base_url
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        frames.insert(frame.task_id.clone(), frame);
    }

    let frame_a = frames.get("node_a").expect("node_a frame");
    let tools_a: Vec<&str> = frame_a
        .allowed_tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert_eq!(tools_a, vec!["echo"]);
    assert_eq!(frame_a.allowed_tools[0].server, "mock");

    let frame_b = frames.get("node_b").expect("node_b frame");
    let tools_b: Vec<&str> = frame_b
        .allowed_tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert_eq!(tools_b, vec!["echo", "inspect_env"]);

    h.shutdown().await;
}

#[tokio::test]
async fn reload_rejects_invalid_accepts_valid_and_gracefully_terminates_orphans() {
    let initial = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![make_stdio_server(
            "s1",
            vec![],
            vec![],
            BTreeMap::new(),
            BTreeMap::new(),
        )],
    };
    let h = TestHarness::start(Some(initial)).await;
    h.wait_server_ready("s1", Duration::from_secs(5)).await;

    let s1_pid = h
        .state
        .mcp
        .get_stdio_supervisor("s1")
        .await
        .unwrap()
        .child_pid()
        .expect("s1 pid");
    assert!(is_pid_alive(s1_pid));

    // Invalid reload returns 422 without disturbing running s1.
    let bad_resp = h
        .client
        .post(format!("{}/v1/mcp/reload", h.base_url))
        .json(&json!({ "servers": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);

    let sup_s1 = h.state.mcp.get_stdio_supervisor("s1").await.unwrap();
    assert_eq!(sup_s1.state(), PeripheralState::Ready);
    assert_eq!(sup_s1.child_pid(), Some(s1_pid));

    // Valid reload replaces s1 with s2; s1 child must be terminated cleanly.
    let updated = McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![make_stdio_server(
            "s2",
            vec![],
            vec![],
            BTreeMap::new(),
            BTreeMap::new(),
        )],
    };
    let ok_resp = h
        .client
        .post(format!("{}/v1/mcp/reload", h.base_url))
        .json(&updated)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), reqwest::StatusCode::OK);
    let summaries: Vec<McpServerSummary> = ok_resp.json().await.unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].server_id, "s2");

    assert!(!is_pid_alive(s1_pid), "old child s1 PID should be gone");

    h.wait_server_ready("s2", Duration::from_secs(5)).await;
    let s2_pid = h
        .state
        .mcp
        .get_stdio_supervisor("s2")
        .await
        .unwrap()
        .child_pid()
        .expect("s2 pid");
    assert!(is_pid_alive(s2_pid));

    let mcp_handle = h.state.mcp.clone();
    let redis_cleanup = h.state.redis.clone();
    h.shutdown().await;
    let _ = mcp_handle;

    assert!(
        !is_pid_alive(s2_pid),
        "s2 PID should be gone after shutdown"
    );

    let mut conn = redis_cleanup;
    let _: () = redis::cmd("DEL")
        .arg(mcp_server_state("s2"))
        .arg(mcp_server_tools("s2"))
        .query_async(&mut conn)
        .await
        .unwrap();
}
