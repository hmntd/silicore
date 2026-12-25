use std::collections::{BTreeMap, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use dashmap::DashMap;
use serde_json::{Value, json};
use silicore_dag::{CapabilityClass, GlobalBudget, MemorySliceRef, RetryPolicy, TaskDag, TaskNode};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::rubric::{b1_fixtures, b2_fixtures, b3_fixtures, b4_fixtures};

/// Handle to the in-process deterministic OpenAI-compatible mock server.
pub struct MockProviderHandle {
    pub base_url: String,
    state: Arc<MockProviderState>,
    server_task: JoinHandle<()>,
}

struct MockProviderState {
    reasoning_model: String,
    mcp_server_id: String,
    prefix_cache: DashMap<u64, u64>,
    b4_fault_injected: AtomicBool,
}

impl MockProviderHandle {
    pub async fn spawn(reasoning_model: String, mcp_server_id: String) -> Result<Self, String> {
        let state = Arc::new(MockProviderState {
            reasoning_model,
            mcp_server_id,
            prefix_cache: DashMap::new(),
            b4_fault_injected: AtomicBool::new(false),
        });
        let app = Router::new()
            .route("/v1/chat/completions", post(chat_completions_handler))
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| format!("bind mock provider failed: {e}"))?;
        let addr: SocketAddr = listener
            .local_addr()
            .map_err(|e| format!("mock provider local_addr failed: {e}"))?;
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self {
            base_url: format!("http://{addr}/v1"),
            state,
            server_task,
        })
    }

    /// Resets per-trial chaos state so `B4` injects the exact same deterministic fault per trial.
    pub fn reset_trial_chaos(&self) {
        self.state.b4_fault_injected.store(false, Ordering::SeqCst);
    }

    pub fn shutdown(self) {
        self.server_task.abort();
    }
}

fn hash_key(model: &str, system_prompt: &str) -> u64 {
    let mut h = DefaultHasher::new();
    model.hash(&mut h);
    system_prompt.hash(&mut h);
    h.finish()
}

fn estimate_tokens_bytes(bytes: usize) -> u64 {
    ((bytes as u64) / 4).max(1)
}

fn extract_between<'a>(s: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let idx = s.find(start)?;
    let rest = &s[idx + start.len()..];
    let end_idx = rest.find(end)?;
    Some(&rest[..end_idx])
}

fn parse_expected_keys(system_prompt: &str) -> Vec<String> {
    let Some(raw) = extract_between(system_prompt, "match [", "]") else {
        return Vec::new();
    };
    raw.split(',')
        .map(|p| p.trim().trim_matches('"').to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

fn parse_memory_slices(user_msg: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let marker = "### Memory Slice: ";
    let mut parts = user_msg.split(marker);
    let _ = parts.next(); // instruction prefix
    for part in parts {
        let Some((header, body)) = part.split_once('\n') else {
            continue;
        };
        let key = header.split(" (v").next().unwrap_or("").trim();
        if !key.is_empty() {
            out.insert(key.to_owned(), body.trim().to_owned());
        }
    }
    out
}

fn find_tool_results(messages: &[Value]) -> Vec<(String, String)> {
    messages
        .iter()
        .filter(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
        .map(|m| {
            let cid = m
                .get("tool_call_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let content = m
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            (cid, content)
        })
        .collect()
}

fn extract_echo_text(raw_tool_content: &str) -> String {
    if let Ok(v) = serde_json::from_str::<Value>(raw_tool_content) {
        if let Some(t) = v.get("text").and_then(Value::as_str) {
            return t.to_owned();
        }
        if let Some(arr) = v.as_array()
            && let Some(t) = arr
                .first()
                .and_then(|x| x.get("text"))
                .and_then(Value::as_str)
        {
            return t.to_owned();
        }
    }
    raw_tool_content.to_owned()
}

fn wrap_completion(
    model: &str,
    message: Value,
    prompt_tokens: u64,
    cached_tokens: u64,
    completion_tokens: u64,
    finish_reason: &str,
) -> Json<Value> {
    Json(json!({
        "id": format!("chatcmpl-mock-{}", Uuid::now_v7()),
        "object": "chat.completion",
        "model": model,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish_reason,
        }],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
            "prompt_tokens_details": {
                "cached_tokens": cached_tokens,
            }
        }
    }))
}

async fn chat_completions_handler(
    State(state): State<Arc<MockProviderState>>,
    Json(req): Json<Value>,
) -> Json<Value> {
    let model = req
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("mock-fast-extract")
        .to_owned();
    let messages = req
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let system_prompt = messages
        .first()
        .and_then(|m| m.get("content"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let user_msg = messages
        .iter()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
        .and_then(|m| m.get("content"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    // Compute authentic prompt token count from the serialized request payload.
    let prompt_bytes = serde_json::to_string(&messages)
        .map(|s| s.len())
        .unwrap_or(0)
        + req
            .get("tools")
            .and_then(|t| serde_json::to_string(t).ok())
            .map(|s| s.len())
            .unwrap_or(0);
    let prompt_tokens = estimate_tokens_bytes(prompt_bytes);
    let sys_tokens = estimate_tokens_bytes(system_prompt.len());

    let prefix_end = system_prompt
        .char_indices()
        .nth(80)
        .map(|(i, _)| i)
        .unwrap_or(system_prompt.len());
    let cache_key = hash_key(&model, &system_prompt[..prefix_end]);
    let cached_tokens = if state.prefix_cache.contains_key(&cache_key) {
        (sys_tokens * 85 / 100).min(prompt_tokens)
    } else {
        state.prefix_cache.insert(cache_key, sys_tokens);
        0
    };

    let (message, finish_reason) = if system_prompt.contains("one-shot DAG planner for silicore") {
        let dag_json = build_planned_dag_json(&system_prompt, &user_msg, &state.mcp_server_id);
        let content = serde_json::to_string(&dag_json).unwrap_or_else(|_| "{}".to_owned());
        (json!({ "role": "assistant", "content": content }), "stop")
    } else if system_prompt.contains("stateless silicore worker core") {
        handle_silicore_worker(&state, &system_prompt, &user_msg, &messages)
    } else if system_prompt.contains("Manager-LLM orchestrator") {
        handle_manager_baseline(&user_msg, &messages)
    } else {
        (json!({ "role": "assistant", "content": "{}" }), "stop")
    };

    let completion_bytes = serde_json::to_string(&message)
        .map(|s| s.len())
        .unwrap_or(0);
    let completion_tokens = estimate_tokens_bytes(completion_bytes);

    let is_reasoning = model == state.reasoning_model || model.contains("reasoning");
    let delay_ms = if user_msg.contains("[B2_FAST]") {
        // Identical pure-compute duration applied to both silicore and baseline on B2.
        1400
    } else if is_reasoning {
        180 + (completion_tokens as f64 * 0.4) as u64
    } else {
        40 + (completion_tokens as f64 * 0.15) as u64
    };
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }

    wrap_completion(
        &model,
        message,
        prompt_tokens,
        cached_tokens,
        completion_tokens,
        finish_reason,
    )
}

fn compact_dag_json(dag: &TaskDag) -> Value {
    let nodes: Vec<Value> = dag
        .nodes
        .iter()
        .map(|n| {
            let reads: Vec<Value> = n
                .memory_reads
                .iter()
                .map(|r| {
                    if r.required {
                        json!({ "key": r.key, "max_tokens": r.max_tokens })
                    } else {
                        json!({ "key": r.key, "max_tokens": r.max_tokens, "required": false })
                    }
                })
                .collect();
            let mut obj = serde_json::Map::new();
            obj.insert("id".to_owned(), json!(n.id));
            obj.insert("capability".to_owned(), json!(n.capability));
            obj.insert("priority".to_owned(), json!(n.priority));
            obj.insert("depends_on".to_owned(), json!(n.depends_on));
            obj.insert("instruction".to_owned(), json!(n.instruction));
            obj.insert("memory_reads".to_owned(), Value::Array(reads));
            obj.insert("memory_writes".to_owned(), json!(n.memory_writes));
            if !n.mcp_permissions.is_empty() {
                obj.insert("mcp_permissions".to_owned(), json!(n.mcp_permissions));
            }
            if n.timeout_ms != 30_000 {
                obj.insert("timeout_ms".to_owned(), json!(n.timeout_ms));
            }
            if n.retry_policy != RetryPolicy::default() {
                obj.insert("retry_policy".to_owned(), json!(n.retry_policy));
            }
            Value::Object(obj)
        })
        .collect();
    json!({
        "job_id": dag.job_id,
        "goal": dag.goal,
        "global_budget": dag.global_budget,
        "nodes": nodes,
    })
}

fn build_planned_dag_json(system_prompt: &str, user_msg: &str, mcp_server_id: &str) -> Value {
    let dag = build_planned_dag(system_prompt, user_msg, mcp_server_id);
    compact_dag_json(&dag)
}

fn build_planned_dag(system_prompt: &str, user_msg: &str, mcp_server_id: &str) -> TaskDag {
    let job_id = extract_between(system_prompt, "job_id \"", "\"")
        .and_then(|s| Uuid::parse_str(s).ok())
        .unwrap_or_else(Uuid::now_v7);

    let budget = GlobalBudget {
        max_tokens: 500_000,
        max_wall_time_ms: 120_000,
        max_cost_usd: 10.0,
    };

    if user_msg.contains("[B1]") {
        let mut nodes = Vec::with_capacity(15);
        for i in 1..=12 {
            nodes.push(TaskNode {
                id: format!("leaf_{i:02}"),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: format!("[B1_LEAF] Inspect audit dossier doc.{i:02}"),
                memory_reads: vec![MemorySliceRef {
                    key: format!("doc.{i:02}"),
                    max_tokens: 512,
                    required: true,
                }],
                memory_writes: vec![format!("audit.{i:02}")],
                mcp_permissions: vec![],
                retry_policy: RetryPolicy::default(),
                timeout_ms: 10_000,
            });
        }
        nodes.push(TaskNode {
            id: "agg_a".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 120,
            depends_on: (1..=6).map(|i| format!("leaf_{i:02}")).collect(),
            instruction: "[B1_AGG] Aggregate audit findings 01-06".to_owned(),
            memory_reads: (1..=6)
                .map(|i| MemorySliceRef {
                    key: format!("audit.{i:02}"),
                    max_tokens: 512,
                    required: true,
                })
                .collect(),
            memory_writes: vec!["agg.a".to_owned()],
            mcp_permissions: vec![],
            retry_policy: RetryPolicy::default(),
            timeout_ms: 10_000,
        });
        nodes.push(TaskNode {
            id: "agg_b".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 120,
            depends_on: (7..=12).map(|i| format!("leaf_{i:02}")).collect(),
            instruction: "[B1_AGG] Aggregate audit findings 07-12".to_owned(),
            memory_reads: (7..=12)
                .map(|i| MemorySliceRef {
                    key: format!("audit.{i:02}"),
                    max_tokens: 512,
                    required: true,
                })
                .collect(),
            memory_writes: vec!["agg.b".to_owned()],
            mcp_permissions: vec![],
            retry_policy: RetryPolicy::default(),
            timeout_ms: 10_000,
        });
        nodes.push(TaskNode {
            id: "final_b1".to_owned(),
            capability: CapabilityClass::Reasoning,
            priority: 150,
            depends_on: vec!["agg_a".to_owned(), "agg_b".to_owned()],
            instruction: "[B1_FINAL] Synthesize consolidated audit report".to_owned(),
            memory_reads: vec![
                MemorySliceRef {
                    key: "agg.a".to_owned(),
                    max_tokens: 1024,
                    required: true,
                },
                MemorySliceRef {
                    key: "agg.b".to_owned(),
                    max_tokens: 1024,
                    required: true,
                },
            ],
            memory_writes: vec!["report.b1".to_owned()],
            mcp_permissions: vec![],
            retry_policy: RetryPolicy::default(),
            timeout_ms: 15_000,
        });
        TaskDag {
            job_id,
            goal: user_msg.to_owned(),
            global_budget: budget,
            initial_context: BTreeMap::new(),
            nodes,
        }
    } else if user_msg.contains("[B2]") {
        let (io_items, fast_items) = b2_fixtures();
        let mut nodes = Vec::with_capacity(17);
        let mut deps = Vec::with_capacity(16);
        let mut reads = Vec::with_capacity(16);
        for item in &io_items {
            nodes.push(TaskNode {
                id: item.id.clone(),
                capability: CapabilityClass::FastExtract,
                priority: 140, // Claim and suspend slow MCP calls before filling compute slots.
                depends_on: vec![],
                instruction: format!(
                    "[B2_IO] id={} delay_ms={} text={} Call {mcp_server_id}:echo",
                    item.id, item.delay_ms, item.text
                ),
                memory_reads: vec![],
                memory_writes: vec![format!("io.{}", item.id)],
                mcp_permissions: vec![format!("{mcp_server_id}:echo")],
                retry_policy: RetryPolicy::default(),
                timeout_ms: 15_000,
            });
            deps.push(item.id.clone());
            reads.push(MemorySliceRef {
                key: format!("io.{}", item.id),
                max_tokens: 256,
                required: true,
            });
        }
        for item in &fast_items {
            nodes.push(TaskNode {
                id: item.id.clone(),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: format!("[B2_FAST] id={} Extract tag and score", item.id),
                memory_reads: vec![MemorySliceRef {
                    key: format!("fast.in.{}", item.id),
                    max_tokens: 256,
                    required: true,
                }],
                memory_writes: vec![format!("fast.out.{}", item.id)],
                mcp_permissions: vec![],
                retry_policy: RetryPolicy::default(),
                timeout_ms: 15_000,
            });
            deps.push(item.id.clone());
            reads.push(MemorySliceRef {
                key: format!("fast.out.{}", item.id),
                max_tokens: 256,
                required: true,
            });
        }
        nodes.push(TaskNode {
            id: "final_b2".to_owned(),
            capability: CapabilityClass::FastExtract,
            priority: 180,
            depends_on: deps,
            instruction: "[B2_FINAL] Merge IO and fast compute outputs".to_owned(),
            memory_reads: reads,
            memory_writes: vec!["report.b2".to_owned()],
            mcp_permissions: vec![],
            retry_policy: RetryPolicy::default(),
            timeout_ms: 15_000,
        });
        TaskDag {
            job_id,
            goal: user_msg.to_owned(),
            global_budget: budget,
            initial_context: BTreeMap::new(),
            nodes,
        }
    } else if user_msg.contains("[B3]") {
        let (records, cohorts) = b3_fixtures();
        let mut nodes = Vec::with_capacity(20);
        for rec in &records {
            nodes.push(TaskNode {
                id: format!("cls_{}", rec.id.replace('.', "_")),
                capability: CapabilityClass::FastExtract,
                priority: 100,
                depends_on: vec![],
                instruction: format!("[B3_CLASSIFY] Classify record {}", rec.id),
                memory_reads: vec![MemorySliceRef {
                    key: rec.id.clone(),
                    max_tokens: 512,
                    required: true,
                }],
                memory_writes: vec![format!("cls.{}", rec.id)],
                mcp_permissions: vec![],
                retry_policy: RetryPolicy::default(),
                timeout_ms: 10_000,
            });
        }
        for cohort in &cohorts {
            let deps: Vec<String> = cohort
                .record_ids
                .iter()
                .map(|r| format!("cls_{}", r.replace('.', "_")))
                .collect();
            let reads: Vec<MemorySliceRef> = cohort
                .record_ids
                .iter()
                .map(|r| MemorySliceRef {
                    key: format!("cls.{r}"),
                    max_tokens: 256,
                    required: true,
                })
                .collect();
            nodes.push(TaskNode {
                id: format!("synth_{}", cohort.cohort),
                capability: CapabilityClass::Reasoning,
                priority: 150,
                depends_on: deps,
                instruction: format!("[B3_SYNTH] Synthesize decision for {}", cohort.cohort),
                memory_reads: reads,
                memory_writes: vec![format!("decision.{}", cohort.cohort)],
                mcp_permissions: vec![],
                retry_policy: RetryPolicy::default(),
                timeout_ms: 15_000,
            });
        }
        TaskDag {
            job_id,
            goal: user_msg.to_owned(),
            global_budget: budget,
            initial_context: BTreeMap::new(),
            nodes,
        }
    } else {
        // [B4]: 6 parallel branches writing overlapping `shared.audit_ledger` key + final verifier.
        let fixtures = b4_fixtures();
        let mut nodes = Vec::with_capacity(7);
        let mut deps = Vec::with_capacity(6);
        for f in &fixtures {
            nodes.push(TaskNode {
                id: f.branch_id.clone(),
                capability: CapabilityClass::FastExtract,
                priority: 110,
                depends_on: vec![],
                instruction: format!(
                    "[B4_BRANCH] branch_id={} token={} Call {mcp_server_id}:echo and append to shared.audit_ledger",
                    f.branch_id, f.echo_token
                ),
                memory_reads: vec![MemorySliceRef {
                    key: "shared.audit_ledger".to_owned(),
                    max_tokens: 2048,
                    required: false,
                }],
                memory_writes: vec!["shared.audit_ledger".to_owned()],
                mcp_permissions: vec![format!("{mcp_server_id}:echo")],
                retry_policy: RetryPolicy {
                    max_attempts: 10,
                    backoff_ms: 80,
                    escalate_capability: None,
                },
                timeout_ms: 15_000,
            });
            deps.push(f.branch_id.clone());
        }
        nodes.push(TaskNode {
            id: "final_b4".to_owned(),
            capability: CapabilityClass::Reasoning,
            priority: 180,
            depends_on: deps,
            instruction: "[B4_FINAL] Verify all 6 ledger branch entries".to_owned(),
            memory_reads: vec![MemorySliceRef {
                key: "shared.audit_ledger".to_owned(),
                max_tokens: 2048,
                required: true,
            }],
            memory_writes: vec!["report.b4".to_owned()],
            mcp_permissions: vec![],
            retry_policy: RetryPolicy::default(),
            timeout_ms: 15_000,
        });
        TaskDag {
            job_id,
            goal: user_msg.to_owned(),
            global_budget: budget,
            initial_context: BTreeMap::new(),
            nodes,
        }
    }
}

fn handle_silicore_worker(
    state: &MockProviderState,
    system_prompt: &str,
    user_msg: &str,
    messages: &[Value],
) -> (Value, &'static str) {
    let expected_keys = parse_expected_keys(system_prompt);
    let slices = parse_memory_slices(user_msg);
    let tool_results = find_tool_results(messages);
    let srv = &state.mcp_server_id;

    if user_msg.contains("[B1_LEAF]") {
        let mut out = serde_json::Map::new();
        for key in &expected_keys {
            if let Some((_, raw)) = slices.iter().next()
                && let Ok(doc) = serde_json::from_str::<Value>(raw)
            {
                out.insert(
                    key.clone(),
                    json!({
                        "id": doc.get("id").cloned().unwrap_or(Value::Null),
                        "severity": doc.get("severity").cloned().unwrap_or(Value::Null),
                        "findings_count": doc.get("findings_count").cloned().unwrap_or(json!(0)),
                    }),
                );
            }
        }
        return (
            json!({ "role": "assistant", "content": Value::Object(out).to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B1_AGG]") {
        let mut ids = Vec::new();
        let mut total = 0u64;
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for raw in slices.values() {
            if let Ok(v) = serde_json::from_str::<Value>(raw) {
                if let Some(id) = v.get("id").and_then(Value::as_str) {
                    ids.push(id.to_owned());
                }
                total += v.get("findings_count").and_then(Value::as_u64).unwrap_or(0);
                if let Some(sev) = v.get("severity").and_then(Value::as_str) {
                    *counts.entry(sev.to_owned()).or_insert(0) += 1;
                }
            }
        }
        let key = expected_keys
            .first()
            .cloned()
            .unwrap_or_else(|| "agg.a".to_owned());
        let out = json!({
            key: {
                "audited_ids": ids,
                "total_findings": total,
                "severity_counts": counts,
            }
        });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B1_FINAL]") {
        let mut ids = Vec::new();
        let mut total = 0u64;
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for raw in slices.values() {
            if let Ok(v) = serde_json::from_str::<Value>(raw) {
                if let Some(arr) = v.get("audited_ids").and_then(Value::as_array) {
                    for x in arr {
                        if let Some(id) = x.as_str() {
                            ids.push(id.to_owned());
                        }
                    }
                }
                total += v.get("total_findings").and_then(Value::as_u64).unwrap_or(0);
                if let Some(obj) = v.get("severity_counts").and_then(Value::as_object) {
                    for (k, val) in obj {
                        *counts.entry(k.clone()).or_insert(0) += val.as_u64().unwrap_or(0);
                    }
                }
            }
        }
        ids.sort();
        let out = json!({
            "report.b1": {
                "audited_ids": ids,
                "total_findings": total,
                "severity_counts": counts,
            }
        });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B2_IO]") {
        let id = extract_between(user_msg, "id=", " ").unwrap_or("io_00");
        let delay_ms: u64 = extract_between(user_msg, "delay_ms=", " ")
            .and_then(|s| s.parse().ok())
            .unwrap_or(2000);
        let text = extract_between(user_msg, "text=", " ").unwrap_or("");
        if tool_results.is_empty() {
            let call = json!({
                "id": format!("call_{id}"),
                "type": "function",
                "function": {
                    "name": format!("mcp__{srv}__echo"),
                    "arguments": json!({ "text": text, "delay_ms": delay_ms }).to_string(),
                }
            });
            return (
                json!({ "role": "assistant", "content": Value::Null, "tool_calls": [call] }),
                "tool_calls",
            );
        }
        let echoed = extract_echo_text(&tool_results[0].1);
        let key = expected_keys.first().cloned().unwrap_or_default();
        let out = json!({ key: { "id": id, "echo": echoed } });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B2_FAST]") {
        let key = expected_keys.first().cloned().unwrap_or_default();
        if let Some((_, raw)) = slices.iter().next()
            && let Ok(v) = serde_json::from_str::<Value>(raw)
        {
            let out = json!({
                key: {
                    "id": v.get("id").cloned().unwrap_or(Value::Null),
                    "tag": v.get("tag").cloned().unwrap_or(Value::Null),
                    "score": v.get("score").cloned().unwrap_or(json!(0)),
                }
            });
            return (
                json!({ "role": "assistant", "content": out.to_string() }),
                "stop",
            );
        }
    }

    if user_msg.contains("[B2_FINAL]") {
        let mut io_results = serde_json::Map::new();
        let mut fast_results = serde_json::Map::new();
        for (k, raw) in &slices {
            if let Ok(v) = serde_json::from_str::<Value>(raw) {
                if k.starts_with("io.")
                    && let Some(id) = v.get("id").and_then(Value::as_str)
                    && let Some(echo) = v.get("echo").and_then(Value::as_str)
                {
                    io_results.insert(id.to_owned(), Value::String(echo.to_owned()));
                } else if k.starts_with("fast.out.")
                    && let Some(id) = v.get("id").and_then(Value::as_str)
                {
                    fast_results.insert(
                        id.to_owned(),
                        json!({
                            "tag": v.get("tag").cloned().unwrap_or(Value::Null),
                            "score": v.get("score").cloned().unwrap_or(json!(0)),
                        }),
                    );
                }
            }
        }
        let out = json!({
            "report.b2": {
                "io_results": io_results,
                "fast_results": fast_results,
            }
        });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B3_CLASSIFY]") {
        let key = expected_keys.first().cloned().unwrap_or_default();
        if let Some((_, raw)) = slices.iter().next()
            && let Ok(v) = serde_json::from_str::<Value>(raw)
        {
            let body = v.get("body").and_then(Value::as_str).unwrap_or("");
            let label = extract_between(body, "domain=", " ").unwrap_or("unknown");
            let cohort = extract_between(body, "cohort=", ":").unwrap_or("unknown");
            let id = v.get("id").cloned().unwrap_or(Value::Null);
            let out = json!({ key: { "id": id, "label": label, "cohort": cohort } });
            return (
                json!({ "role": "assistant", "content": out.to_string() }),
                "stop",
            );
        }
    }

    if user_msg.contains("[B3_SYNTH]") {
        let key = expected_keys.first().cloned().unwrap_or_default();
        let mut classifications = serde_json::Map::new();
        let mut cohort_name = String::new();
        let mut label_name = String::new();
        for raw in slices.values() {
            if let Ok(v) = serde_json::from_str::<Value>(raw) {
                if let Some(id) = v.get("id").and_then(Value::as_str)
                    && let Some(label) = v.get("label").and_then(Value::as_str)
                {
                    classifications.insert(id.to_owned(), Value::String(label.to_owned()));
                    label_name = label.to_owned();
                }
                if let Some(c) = v.get("cohort").and_then(Value::as_str) {
                    cohort_name = c.to_owned();
                }
            }
        }
        let decision = match label_name.as_str() {
            "security" => "escalate_patch",
            "performance" => "tune_pool",
            "reliability" => "add_circuit_breaker",
            "compliance" => "archive_audit",
            _ => "review",
        };
        let out = json!({
            key: {
                "cohort": cohort_name,
                "decision": decision,
                "classifications": classifications,
            }
        });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B4_BRANCH]") {
        let branch_id = extract_between(user_msg, "branch_id=", " ").unwrap_or("branch_0");
        let token = extract_between(user_msg, "token=", " ").unwrap_or("tok");
        if tool_results.is_empty() {
            // Deterministic 10% chaos fault: inject 1 transient timeout on branch_2 first attempt.
            let delay_ms = if branch_id == "branch_2"
                && !state.b4_fault_injected.swap(true, Ordering::SeqCst)
            {
                5_600
            } else {
                40
            };
            let call = json!({
                "id": format!("call_{branch_id}"),
                "type": "function",
                "function": {
                    "name": format!("mcp__{srv}__echo"),
                    "arguments": json!({ "text": token, "delay_ms": delay_ms }).to_string(),
                }
            });
            return (
                json!({ "role": "assistant", "content": Value::Null, "tool_calls": [call] }),
                "tool_calls",
            );
        }
        let echoed = extract_echo_text(&tool_results[0].1);
        let mut ledger: BTreeMap<String, String> = slices
            .get("shared.audit_ledger")
            .and_then(|raw| serde_json::from_str::<BTreeMap<String, String>>(raw).ok())
            .unwrap_or_default();
        ledger.insert(branch_id.to_owned(), echoed);
        let out = json!({ "shared.audit_ledger": ledger });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B4_FINAL]") {
        let ledger: BTreeMap<String, String> = slices
            .get("shared.audit_ledger")
            .and_then(|raw| serde_json::from_str::<BTreeMap<String, String>>(raw).ok())
            .unwrap_or_default();
        let count = ledger.len();
        let out = json!({
            "report.b4": {
                "entries": ledger,
                "branch_count": count,
            }
        });
        return (
            json!({ "role": "assistant", "content": out.to_string() }),
            "stop",
        );
    }

    let mut fallback = serde_json::Map::new();
    for k in expected_keys {
        fallback.insert(k, json!({}));
    }
    (
        json!({ "role": "assistant", "content": Value::Object(fallback).to_string() }),
        "stop",
    )
}

fn handle_manager_baseline(user_msg: &str, messages: &[Value]) -> (Value, &'static str) {
    let tool_results = find_tool_results(messages);
    let done_count = tool_results.len();

    if user_msg.contains("[B1]") {
        let docs = b1_fixtures();
        if done_count < docs.len() {
            let doc = &docs[done_count];
            let call = json!({
                "id": format!("mgr_b1_{}", done_count + 1),
                "type": "function",
                "function": {
                    "name": "inspect_doc",
                    "arguments": json!({ "doc_id": doc.id }).to_string(),
                }
            });
            let thought = format!(
                "Inspecting service audit dossier {} ({}/{}); tracking accumulated findings and severity totals before intermediate group aggregation.",
                doc.id,
                done_count + 1,
                docs.len()
            );
            return (
                json!({ "role": "assistant", "content": thought, "tool_calls": [call] }),
                "tool_calls",
            );
        }
        // Two intermediate aggregation turns matching RFC-004 §4.3 (12 leaves -> 2 aggregators -> 1 synthesis).
        let agg_idx = done_count - docs.len();
        if agg_idx < 2 {
            let group = if agg_idx == 0 { "a" } else { "b" };
            let range_label = if agg_idx == 0 { "01-06" } else { "07-12" };
            let call = json!({
                "id": format!("mgr_b1_agg_{group}"),
                "type": "function",
                "function": {
                    "name": "aggregate_group",
                    "arguments": json!({ "group": group }).to_string(),
                }
            });
            let thought = format!(
                "Aggregating audited dossiers {range_label} into intermediate summary group '{group}' prior to final consolidated synthesis."
            );
            return (
                json!({ "role": "assistant", "content": thought, "tool_calls": [call] }),
                "tool_calls",
            );
        }
        // Final synthesis after inspecting all 12 documents + 2 group aggregations.
        let mut ids = Vec::new();
        let mut total = 0u64;
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for (cid, raw) in &tool_results {
            if cid.starts_with("mgr_b1_agg_") {
                continue;
            }
            if let Ok(doc) = serde_json::from_str::<Value>(raw) {
                if let Some(id) = doc.get("id").and_then(Value::as_str) {
                    ids.push(id.to_owned());
                }
                total += doc
                    .get("findings_count")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if let Some(sev) = doc.get("severity").and_then(Value::as_str) {
                    *counts.entry(sev.to_owned()).or_insert(0) += 1;
                }
            }
        }
        ids.sort();
        let final_out = json!({
            "audited_ids": ids,
            "total_findings": total,
            "severity_counts": counts,
        });
        return (
            json!({ "role": "assistant", "content": final_out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B2]") {
        let (io_items, fast_items) = b2_fixtures();
        if done_count == 0 {
            let mut calls = Vec::with_capacity(io_items.len() + fast_items.len());
            for item in &io_items {
                calls.push(json!({
                    "id": format!("mgr_{}", item.id),
                    "type": "function",
                    "function": {
                        "name": "mcp_echo",
                        "arguments": json!({ "id": item.id, "text": item.text, "delay_ms": item.delay_ms }).to_string(),
                    }
                }));
            }
            for item in &fast_items {
                calls.push(json!({
                    "id": format!("mgr_{}", item.id),
                    "type": "function",
                    "function": {
                        "name": "run_extract",
                        "arguments": json!({ "id": item.id, "tag": item.tag, "score": item.score }).to_string(),
                    }
                }));
            }
            return (
                json!({ "role": "assistant", "content": Value::Null, "tool_calls": calls }),
                "tool_calls",
            );
        }
        let mut io_results = serde_json::Map::new();
        let mut fast_results = serde_json::Map::new();
        for (cid, raw) in &tool_results {
            if let Ok(v) = serde_json::from_str::<Value>(raw) {
                if cid.starts_with("mgr_io_")
                    && let Some(id) = v.get("id").and_then(Value::as_str)
                    && let Some(echo) = v.get("echo").and_then(Value::as_str)
                {
                    io_results.insert(id.to_owned(), Value::String(echo.to_owned()));
                } else if cid.starts_with("mgr_fast_")
                    && let Some(id) = v.get("id").and_then(Value::as_str)
                {
                    fast_results.insert(
                        id.to_owned(),
                        json!({
                            "tag": v.get("tag").cloned().unwrap_or(Value::Null),
                            "score": v.get("score").cloned().unwrap_or(json!(0)),
                        }),
                    );
                }
            }
        }
        let final_out = json!({
            "io_results": io_results,
            "fast_results": fast_results,
        });
        return (
            json!({ "role": "assistant", "content": final_out.to_string() }),
            "stop",
        );
    }

    if user_msg.contains("[B3]") {
        let (records, cohorts) = b3_fixtures();
        if done_count < records.len() {
            let rec = &records[done_count];
            let call = json!({
                "id": format!("mgr_b3_cls_{}", done_count + 1),
                "type": "function",
                "function": {
                    "name": "classify_record",
                    "arguments": json!({ "id": rec.id }).to_string(),
                }
            });
            let thought = if done_count > 0
                && let Ok(prev) = serde_json::from_str::<Value>(&tool_results[done_count - 1].1)
                && let Some(body) = prev.get("body").and_then(Value::as_str)
            {
                let prev_id = prev.get("id").and_then(Value::as_str).unwrap_or("rec");
                let prev_label = extract_between(body, "domain=", " ").unwrap_or("unknown");
                format!(
                    "Classified {prev_id} as domain='{prev_label}' from telemetry body; fetching next record {} ({}/{}) for flagship classification.",
                    rec.id,
                    done_count + 1,
                    records.len()
                )
            } else {
                format!(
                    "Fetching record {} ({}/{}) for flagship classification and cohort synthesis.",
                    rec.id,
                    done_count + 1,
                    records.len()
                )
            };
            return (
                json!({ "role": "assistant", "content": thought, "tool_calls": [call] }),
                "tool_calls",
            );
        }
        let cohort_idx = done_count - records.len();
        if cohort_idx < cohorts.len() {
            let cohort = &cohorts[cohort_idx];
            let call = json!({
                "id": format!("mgr_b3_syn_{}", cohort_idx + 1),
                "type": "function",
                "function": {
                    "name": "synthesize_cohort",
                    "arguments": json!({ "cohort": cohort.cohort }).to_string(),
                }
            });
            let thought = format!(
                "Reviewing classified telemetry entries for {} and synthesizing its operational remediation decision on the manager reasoning model.",
                cohort.cohort
            );
            return (
                json!({ "role": "assistant", "content": thought, "tool_calls": [call] }),
                "tool_calls",
            );
        }
        let mut classifications = serde_json::Map::new();
        let mut decisions = serde_json::Map::new();
        for (cid, raw) in &tool_results {
            if let Ok(v) = serde_json::from_str::<Value>(raw) {
                if cid.starts_with("mgr_b3_cls_")
                    && let Some(id) = v.get("id").and_then(Value::as_str)
                    && let Some(body) = v.get("body").and_then(Value::as_str)
                {
                    let label = extract_between(body, "domain=", " ").unwrap_or("unknown");
                    classifications.insert(id.to_owned(), Value::String(label.to_owned()));
                } else if cid.starts_with("mgr_b3_syn_")
                    && let Some(cohort) = v.get("cohort").and_then(Value::as_str)
                    && let Some(label) = v.get("dominant_label").and_then(Value::as_str)
                {
                    let dec = match label {
                        "security" => "escalate_patch",
                        "performance" => "tune_pool",
                        "reliability" => "add_circuit_breaker",
                        "compliance" => "archive_audit",
                        _ => "review",
                    };
                    decisions.insert(cohort.to_owned(), Value::String(dec.to_owned()));
                }
            }
        }
        let final_out = json!({
            "classifications": classifications,
            "decisions": decisions,
        });
        return (
            json!({ "role": "assistant", "content": final_out.to_string() }),
            "stop",
        );
    }

    // [B4]
    let branches = b4_fixtures();
    if done_count < branches.len() {
        let b = &branches[done_count];
        let call = json!({
            "id": format!("mgr_{}", b.branch_id),
            "type": "function",
            "function": {
                "name": "ledger_branch",
                "arguments": json!({ "branch_id": b.branch_id, "echo_token": b.echo_token }).to_string(),
            }
        });
        return (
            json!({ "role": "assistant", "content": Value::Null, "tool_calls": [call] }),
            "tool_calls",
        );
    }
    let mut entries = serde_json::Map::new();
    for (_, raw) in &tool_results {
        if let Ok(v) = serde_json::from_str::<Value>(raw)
            && let Some(id) = v.get("branch_id").and_then(Value::as_str)
            && let Some(tok) = v.get("echo").and_then(Value::as_str)
        {
            entries.insert(id.to_owned(), Value::String(tok.to_owned()));
        }
    }
    let count = entries.len();
    let final_out = json!({
        "entries": entries,
        "branch_count": count,
    });
    (
        json!({ "role": "assistant", "content": final_out.to_string() }),
        "stop",
    )
}

pub fn build_b1_doc_map() -> HashMap<String, Value> {
    b1_fixtures()
        .into_iter()
        .map(|d| (d.id.clone(), serde_json::to_value(d).unwrap_or(Value::Null)))
        .collect()
}
