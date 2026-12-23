use std::collections::BTreeMap;
use std::env;
use std::sync::OnceLock;
use std::time::Duration;

use redis::AsyncCommands;
use serde_json::{Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, MemorySliceRef, RetryPolicy, TaskDag, TaskNode};
use silicore_kernel::build_router;
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig, now_ms};
use silicore_kernel::worker::{
    CoreHealth, CoreHeartbeat, CorePricing, CoreRegistration, SupportedFeatures, TokenUsage,
    WorkerExecutionResult, WorkerOutcome,
};
use silicore_mem::{L1Frame, L3_INLINE_MAX_BYTES, l3_artifact};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, MutexGuard, watch};
use uuid::Uuid;

fn test_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

struct TestHarness {
    _guard: MutexGuard<'static, ()>,
    base_url: String,
    state: AppState,
    client: reqwest::Client,
    shutdown_tx: watch::Sender<bool>,
    bg_tasks: Vec<tokio::task::JoinHandle<()>>,
    server_task: tokio::task::JoinHandle<()>,
}

impl TestHarness {
    async fn start(config: KernelConfig) -> Self {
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

        // Ensure no leftover queue/pool entries from an aborted test run interfere.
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

        let pg = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database_url)
            .await
            .expect("connect to postgres");

        let state = AppState::new(redis, pg, config);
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
        }
    }

    async fn register_core(
        &self,
        worker_id: Uuid,
        capability: CapabilityClass,
        pricing: CorePricing,
    ) {
        let reg = CoreRegistration {
            worker_id,
            capability,
            provider: "test".to_owned(),
            model_id: format!("test-{}", capability.as_str()),
            max_concurrent_threads: 4,
            max_l1_tokens: 32_768,
            reserved_output_tokens: 4_096,
            pricing,
            supported_features: SupportedFeatures {
                strict_json_schema: true,
                tool_calling: false,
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

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        self.server_task.abort();
        for h in self.bg_tasks {
            let _ = h.await;
        }
    }
}

fn cheap_pricing() -> CorePricing {
    CorePricing {
        input_usd_per_1m: 0.25,
        cached_input_usd_per_1m: 0.05,
        output_usd_per_1m: 1.0,
    }
}

fn reasoning_pricing() -> CorePricing {
    CorePricing {
        input_usd_per_1m: 3.0,
        cached_input_usd_per_1m: 0.3,
        output_usd_per_1m: 15.0,
    }
}

#[tokio::test]
async fn e2e_diamond_dag_and_mcp_not_implemented() {
    let h = TestHarness::start(KernelConfig::default()).await;

    // Healthcheck must report 200 with both stores ok.
    let hz = h
        .client
        .get(format!("{}/healthz", h.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(hz.status(), reqwest::StatusCode::OK);
    let hz_json: Value = hz.json().await.unwrap();
    assert_eq!(hz_json["redis"], "ok");
    assert_eq!(hz_json["postgres"], "ok");

    let w_fast = Uuid::now_v7();
    let w_reason = Uuid::now_v7();
    h.register_core(w_fast, CapabilityClass::FastExtract, cheap_pricing())
        .await;
    h.register_core(w_reason, CapabilityClass::Reasoning, reasoning_pricing())
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Diamond DAG test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 100_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        nodes: vec![
            TaskNode {
                id: "root".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 200,
                depends_on: vec![],
                instruction: "root step".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["root.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "branch_a".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 150,
                depends_on: vec!["root".to_owned()],
                instruction: "branch a".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "root.out".to_owned(),
                    max_tokens: 512,
                    required: true,
                }],
                memory_writes: vec!["a.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "branch_b".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 150,
                depends_on: vec!["root".to_owned()],
                instruction: "branch b".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "root.out".to_owned(),
                    max_tokens: 512,
                    required: true,
                }],
                memory_writes: vec!["b.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "merge".to_owned(),
                capability: CapabilityClass::Reasoning,
                priority: 120,
                depends_on: vec!["branch_a".to_owned(), "branch_b".to_owned()],
                instruction: "merge results".to_owned(),
                memory_reads: vec![
                    MemorySliceRef {
                        key: "a.out".to_owned(),
                        max_tokens: 512,
                        required: true,
                    },
                    MemorySliceRef {
                        key: "b.out".to_owned(),
                        max_tokens: 512,
                        required: true,
                    },
                ],
                memory_writes: vec!["final.report".to_owned()],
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

    // 1. Pull root on fast worker; first verify McpToolCall returns 501.
    let root_frame: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{w_fast}/next?timeout_ms=3000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(root_frame.task_id, "root");

    let mcp_res = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: "root".to_owned(),
            worker_id: w_fast,
            attempt: root_frame.attempt,
            usage: TokenUsage {
                prompt_tokens: 10,
                cached_tokens: 0,
                completion_tokens: 5,
                latency_ms: 10,
            },
            outcome: WorkerOutcome::McpToolCall {
                assistant_message: serde_json::Map::new(),
                tool_calls: vec![],
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_res.status(), reqwest::StatusCode::NOT_IMPLEMENTED);

    // Complete root.
    let mut root_art = BTreeMap::new();
    root_art.insert("root.out".to_owned(), json!("seed-from-root"));
    let r = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: "root".to_owned(),
            worker_id: w_fast,
            attempt: root_frame.attempt,
            usage: TokenUsage {
                prompt_tokens: 200,
                cached_tokens: 0,
                completion_tokens: 50,
                latency_ms: 15,
            },
            outcome: WorkerOutcome::FinalOutput {
                artifacts: root_art,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    // 2. Complete both branch_a and branch_b in parallel on fast worker.
    let mut seen_branches = Vec::new();
    for _ in 0..2 {
        let f: L1Frame = h
            .client
            .get(format!(
                "{}/v1/cores/{w_fast}/next?timeout_ms=3000",
                h.base_url
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(f.read_versions.get("root.out"), Some(&1));
        seen_branches.push(f.task_id.clone());

        let out_key = f.expected_write_versions.keys().next().unwrap().clone();
        let mut arts = BTreeMap::new();
        arts.insert(out_key, json!(format!("result-{}", f.task_id)));
        let resp = h
            .client
            .post(format!("{}/v1/tasks/result", h.base_url))
            .json(&WorkerExecutionResult {
                job_id,
                task_id: f.task_id,
                worker_id: w_fast,
                attempt: f.attempt,
                usage: TokenUsage {
                    prompt_tokens: 300,
                    cached_tokens: 100,
                    completion_tokens: 60,
                    latency_ms: 20,
                },
                outcome: WorkerOutcome::FinalOutput { artifacts: arts },
            })
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    }
    seen_branches.sort();
    assert_eq!(seen_branches, vec!["branch_a", "branch_b"]);

    // 3. Complete merge on reasoning worker.
    let merge_frame: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{w_reason}/next?timeout_ms=3000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(merge_frame.task_id, "merge");
    assert_eq!(merge_frame.read_versions.get("a.out"), Some(&1));
    assert_eq!(merge_frame.read_versions.get("b.out"), Some(&1));

    let mut merge_art = BTreeMap::new();
    merge_art.insert("final.report".to_owned(), json!({"summary": "ok"}));
    let mresp = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: "merge".to_owned(),
            worker_id: w_reason,
            attempt: merge_frame.attempt,
            usage: TokenUsage {
                prompt_tokens: 500,
                cached_tokens: 0,
                completion_tokens: 100,
                latency_ms: 40,
            },
            outcome: WorkerOutcome::FinalOutput {
                artifacts: merge_art,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(mresp.status(), reqwest::StatusCode::OK);

    // Verify GET /v1/jobs/{job_id} and Postgres persistence.
    let status: Value = h
        .client
        .get(format!("{}/v1/jobs/{job_id}", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["status"], "COMPLETED");
    assert_eq!(status["routing_tokens"], 0);
    assert_eq!(status["nodes"].as_array().unwrap().len(), 4);

    let (pg_status,): (String,) =
        sqlx::query_as("SELECT status FROM silicore_jobs WHERE job_id = $1")
            .bind(job_id)
            .fetch_one(&h.state.pg)
            .await
            .unwrap();
    assert_eq!(pg_status, "COMPLETED");

    // Clean deregistration.
    let _ = h
        .client
        .delete(format!("{}/v1/cores/{w_fast}", h.base_url))
        .send()
        .await;
    let _ = h
        .client
        .delete(format!("{}/v1/cores/{w_reason}", h.base_url))
        .send()
        .await;

    h.shutdown().await;
}

#[tokio::test]
async fn l3_cas_conflict_detection_prevents_silent_overwrite() {
    let config = KernelConfig {
        sweeper_interval_ms: 50,
        dispatch_poll_ms: 25,
        ..KernelConfig::default()
    };
    let h = TestHarness::start(config).await;
    let w = Uuid::now_v7();
    h.register_core(w, CapabilityClass::FastExtract, cheap_pricing())
        .await;

    let job_id = Uuid::now_v7();
    let key = "shared.report";
    let dag = TaskDag {
        job_id,
        goal: "CAS conflict test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 50_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        nodes: vec![
            TaskNode {
                id: "writer_a".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: "write shared report A".to_owned(),
                memory_reads: vec![],
                memory_writes: vec![key.to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy {
                    max_attempts: 3,
                    backoff_ms: 50,
                    escalate_capability: None,
                },
            },
            TaskNode {
                id: "writer_b".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: "write shared report B".to_owned(),
                memory_reads: vec![],
                memory_writes: vec![key.to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy {
                    max_attempts: 3,
                    backoff_ms: 50,
                    escalate_capability: None,
                },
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

    // Pull both parallel frames; both snapshot expected_write_versions["shared.report"] == 0.
    let f1: L1Frame = h
        .client
        .get(format!("{}/v1/cores/{w}/next?timeout_ms=3000", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let f2: L1Frame = h
        .client
        .get(format!("{}/v1/cores/{w}/next?timeout_ms=3000", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f1.expected_write_versions.get(key), Some(&0));
    assert_eq!(f2.expected_write_versions.get(key), Some(&0));

    let (first, second) = if f1.task_id == "writer_a" {
        (f1, f2)
    } else {
        (f2, f1)
    };
    assert_eq!(first.task_id, "writer_a");
    assert_eq!(second.task_id, "writer_b");

    // 1. writer_a commits v1 expecting v0 -> COMPLETED (version 1).
    let mut art_a = BTreeMap::new();
    art_a.insert(key.to_owned(), json!("payload from A"));
    let res_a = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: first.task_id.clone(),
            worker_id: w,
            attempt: first.attempt,
            usage: TokenUsage {
                prompt_tokens: 100,
                cached_tokens: 0,
                completion_tokens: 20,
                latency_ms: 10,
            },
            outcome: WorkerOutcome::FinalOutput { artifacts: art_a },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(res_a.status(), reqwest::StatusCode::OK);
    let body_a: Value = res_a.json().await.unwrap();
    assert_eq!(body_a["status"], "COMPLETED");
    assert_eq!(body_a["committed_versions"][key], 1);

    // 2. writer_b submits with stale expected_write_versions == 0 -> CAS conflict -> RETRY_WAIT.
    let mut art_b_stale = BTreeMap::new();
    art_b_stale.insert(key.to_owned(), json!("stale payload from B"));
    let res_b1 = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: second.task_id.clone(),
            worker_id: w,
            attempt: second.attempt,
            usage: TokenUsage {
                prompt_tokens: 100,
                cached_tokens: 0,
                completion_tokens: 20,
                latency_ms: 10,
            },
            outcome: WorkerOutcome::FinalOutput {
                artifacts: art_b_stale,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(res_b1.status(), reqwest::StatusCode::OK);
    let body_b1: Value = res_b1.json().await.unwrap();
    assert_eq!(body_b1["cas_conflict"], true);
    assert_eq!(body_b1["status"], "RETRY_WAIT");
    assert_eq!(body_b1["expected_version"], 0);
    assert_eq!(body_b1["actual_version"], 1);

    // Redis payload must still belong to writer_a (zero silent overwrite).
    let mut redis = h.state.redis.clone();
    let stored: String = redis
        .hget(l3_artifact(job_id, key), "payload")
        .await
        .unwrap();
    assert_eq!(stored, "payload from A");

    // 3. Sweeper promotes writer_b after backoff; re-dispatched frame has attempt==2 and expected v1.
    let f_retry: L1Frame = h
        .client
        .get(format!("{}/v1/cores/{w}/next?timeout_ms=5000", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f_retry.task_id, "writer_b");
    assert_eq!(f_retry.attempt, 2);
    assert_eq!(f_retry.expected_write_versions.get(key), Some(&1));

    let mut art_b_fresh = BTreeMap::new();
    art_b_fresh.insert(key.to_owned(), json!("fresh payload from B"));
    let res_b2 = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: f_retry.task_id,
            worker_id: w,
            attempt: f_retry.attempt,
            usage: TokenUsage {
                prompt_tokens: 100,
                cached_tokens: 0,
                completion_tokens: 20,
                latency_ms: 10,
            },
            outcome: WorkerOutcome::FinalOutput {
                artifacts: art_b_fresh,
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(res_b2.status(), reqwest::StatusCode::OK);
    let body_b2: Value = res_b2.json().await.unwrap();
    assert_eq!(body_b2["status"], "COMPLETED");
    assert_eq!(body_b2["committed_versions"][key], 2);

    let status: Value = h
        .client
        .get(format!("{}/v1/jobs/{job_id}", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["status"], "COMPLETED");

    let _ = h
        .client
        .delete(format!("{}/v1/cores/{w}", h.base_url))
        .send()
        .await;
    h.shutdown().await;
}

#[tokio::test]
async fn ram_page_out_and_page_in_over_64kb() {
    let h = TestHarness::start(KernelConfig::default()).await;
    let w = Uuid::now_v7();
    h.register_core(w, CapabilityClass::FastExtract, cheap_pricing())
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "RAM paging test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 200_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 5.0,
        },
        nodes: vec![
            TaskNode {
                id: "producer".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: "produce huge artifact".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["blob.large".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "consumer".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec!["producer".to_owned()],
                instruction: "read huge artifact".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "blob.large".to_owned(),
                    max_tokens: 64,
                    required: true,
                }],
                memory_writes: vec!["blob.summary".to_owned()],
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

    let f_prod: L1Frame = h
        .client
        .get(format!("{}/v1/cores/{w}/next?timeout_ms=3000", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f_prod.task_id, "producer");

    // >64 KB payload made of whitespace-delimited tokens so deterministic truncation triggers.
    let mut big_tokens = Vec::new();
    let mut total_bytes = 0usize;
    let mut idx = 0usize;
    while total_bytes <= L3_INLINE_MAX_BYTES + 4096 {
        let tok = format!("tok{idx:05}");
        total_bytes += tok.len() + 1;
        big_tokens.push(tok);
        idx += 1;
    }
    let big_payload = big_tokens.join(" ");
    assert!(big_payload.len() > L3_INLINE_MAX_BYTES);

    let mut arts = BTreeMap::new();
    arts.insert("blob.large".to_owned(), json!(big_payload));
    let r = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: "producer".to_owned(),
            worker_id: w,
            attempt: f_prod.attempt,
            usage: TokenUsage {
                prompt_tokens: 100,
                cached_tokens: 0,
                completion_tokens: 1000,
                latency_ms: 20,
            },
            outcome: WorkerOutcome::FinalOutput { artifacts: arts },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    // Assert Redis marked tier=RAM with pg:// pointer and Postgres stored full payload.
    let mut redis = h.state.redis.clone();
    let tier: String = redis
        .hget(l3_artifact(job_id, "blob.large"), "tier")
        .await
        .unwrap();
    let ptr: String = redis
        .hget(l3_artifact(job_id, "blob.large"), "payload")
        .await
        .unwrap();
    assert_eq!(tier, "RAM");
    assert!(ptr.starts_with(&format!("pg://artifacts/{job_id}/blob.large/1")));

    let (pg_len,): (i32,) = sqlx::query_as(
        "SELECT length(payload) FROM silicore_artifacts WHERE job_id = $1 AND artifact_key = 'blob.large' AND version = 1",
    )
    .bind(job_id)
    .fetch_one(&h.state.pg)
    .await
    .unwrap();
    assert_eq!(pg_len as usize, big_payload.len());

    // Downstream consumer must page it in and truncate deterministically to 64 tokens.
    let f_cons: L1Frame = h
        .client
        .get(format!("{}/v1/cores/{w}/next?timeout_ms=3000", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f_cons.task_id, "consumer");
    assert_eq!(f_cons.slices.len(), 1);
    assert!(
        f_cons.slices[0]
            .content
            .contains("[SILICORE_MMU_TRUNCATED:")
    );
    assert!(f_cons.slices[0].content.contains("tok00000"));
    assert!(
        f_cons.slices[0]
            .content
            .contains(big_tokens.last().unwrap())
    );

    let _ = h
        .client
        .delete(format!("{}/v1/cores/{w}?force=true", h.base_url))
        .send()
        .await;
    h.shutdown().await;
}

#[tokio::test]
async fn dead_core_reaper_evicts_expired_worker_and_reschedules_task() {
    let config = KernelConfig {
        lease_ttl_ms: 600,
        reaper_interval_ms: 150,
        sweeper_interval_ms: 100,
        dispatch_poll_ms: 50,
    };
    let h = TestHarness::start(config).await;

    let dead_worker = Uuid::now_v7();
    let healthy_worker = Uuid::now_v7();
    h.register_core(dead_worker, CapabilityClass::FastExtract, cheap_pricing())
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Dead core reaper test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 10_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 1.0,
        },
        nodes: vec![TaskNode {
            id: "only_task".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 100,
            depends_on: vec![],
            instruction: "do task".to_owned(),
            memory_reads: vec![],
            memory_writes: vec!["res.out".to_owned()],
            mcp_permissions: vec![],
            timeout_ms: 10_000,
            retry_policy: RetryPolicy {
                max_attempts: 3,
                backoff_ms: 50,
                escalate_capability: None,
            },
        }],
    };

    let submit = h
        .client
        .post(format!("{}/v1/jobs", h.base_url))
        .json(&dag)
        .send()
        .await
        .unwrap();
    assert_eq!(submit.status(), reqwest::StatusCode::ACCEPTED);

    // Dead worker claims the task (attempt 1) and stops heartbeating.
    let f1: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{dead_worker}/next?timeout_ms=3000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f1.attempt, 1);

    // Register healthy worker and keep it alive while dead_worker's lease expires.
    h.register_core(
        healthy_worker,
        CapabilityClass::FastExtract,
        cheap_pricing(),
    )
    .await;

    let hb_client = h.client.clone();
    let hb_url = format!("{}/v1/cores/{healthy_worker}/heartbeat", h.base_url);
    let hb_task = tokio::spawn(async move {
        for _ in 0..10 {
            let _ = hb_client
                .post(&hb_url)
                .json(&CoreHeartbeat {
                    worker_id: healthy_worker,
                    timestamp_ms: now_ms(),
                    active_threads: 0,
                    drain_mode: false,
                    health: CoreHealth {
                        upstream_error_rate_1m: 0.0,
                        avg_ttft_ms: 10,
                    },
                })
                .send()
                .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });

    // Healthy worker should receive attempt 2 after reaper reclaims dead_worker's task.
    let f2: L1Frame = h
        .client
        .get(format!(
            "{}/v1/cores/{healthy_worker}/next?timeout_ms=5000",
            h.base_url
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(f2.task_id, "only_task");
    assert_eq!(f2.attempt, 2);

    let mut arts = BTreeMap::new();
    arts.insert("res.out".to_owned(), json!("recovered"));
    let r = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: "only_task".to_owned(),
            worker_id: healthy_worker,
            attempt: f2.attempt,
            usage: TokenUsage {
                prompt_tokens: 50,
                cached_tokens: 0,
                completion_tokens: 10,
                latency_ms: 10,
            },
            outcome: WorkerOutcome::FinalOutput { artifacts: arts },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);

    let status: Value = h
        .client
        .get(format!("{}/v1/jobs/{job_id}", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["status"], "COMPLETED");

    hb_task.abort();
    let _ = h
        .client
        .delete(format!("{}/v1/cores/{healthy_worker}", h.base_url))
        .send()
        .await;
    h.shutdown().await;
}

#[tokio::test]
async fn budget_gate_aborts_job_and_cancels_remaining_nodes() {
    let h = TestHarness::start(KernelConfig::default()).await;
    let w = Uuid::now_v7();
    h.register_core(w, CapabilityClass::Reasoning, reasoning_pricing())
        .await;

    let job_id = Uuid::now_v7();
    let dag = TaskDag {
        job_id,
        goal: "Budget abort test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 100_000,
            max_wall_time_ms: 30_000,
            max_cost_usd: 0.01,
        },
        nodes: vec![
            TaskNode {
                id: "step_1".to_owned(),
                capability: CapabilityClass::Reasoning,
                priority: 100,
                depends_on: vec![],
                instruction: "expensive step".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["s1.out".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy::default(),
            },
            TaskNode {
                id: "step_2".to_owned(),
                capability: CapabilityClass::Reasoning,
                priority: 100,
                depends_on: vec!["step_1".to_owned()],
                instruction: "never runs".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "s1.out".to_owned(),
                    max_tokens: 128,
                    required: true,
                }],
                memory_writes: vec!["s2.out".to_owned()],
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

    let f1: L1Frame = h
        .client
        .get(format!("{}/v1/cores/{w}/next?timeout_ms=3000", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // 10_000 output tokens at $15/1M = $0.15 > $0.01 budget.
    let mut arts = BTreeMap::new();
    arts.insert("s1.out".to_owned(), json!("done"));
    let r = h
        .client
        .post(format!("{}/v1/tasks/result", h.base_url))
        .json(&WorkerExecutionResult {
            job_id,
            task_id: "step_1".to_owned(),
            worker_id: w,
            attempt: f1.attempt,
            usage: TokenUsage {
                prompt_tokens: 1000,
                cached_tokens: 0,
                completion_tokens: 10_000,
                latency_ms: 50,
            },
            outcome: WorkerOutcome::FinalOutput { artifacts: arts },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let r_json: Value = r.json().await.unwrap();
    assert_eq!(r_json["status"], "JOB_BUDGET_ABORTED");

    let status: Value = h
        .client
        .get(format!("{}/v1/jobs/{job_id}", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["status"], "FAILED");
    assert_eq!(status["abort_reason"], "BUDGET_EXCEEDED");
    for node in status["nodes"].as_array().unwrap() {
        assert_eq!(node["state"], "CANCELLED");
    }

    let (pg_status,): (String,) =
        sqlx::query_as("SELECT status FROM silicore_jobs WHERE job_id = $1")
            .bind(job_id)
            .fetch_one(&h.state.pg)
            .await
            .unwrap();
    assert_eq!(pg_status, "FAILED");

    let _ = h
        .client
        .delete(format!("{}/v1/cores/{w}", h.base_url))
        .send()
        .await;
    h.shutdown().await;
}
