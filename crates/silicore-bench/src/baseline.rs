use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use silicore_kernel::worker::CorePricing;
use silicore_mcp::{
    CircuitBreakerConfig, McpServerConfig, McpTransport, PeripheralLimits, PeripheralState,
    StdioPeripheralSupervisor,
};
use tokio::sync::Semaphore;

use crate::rubric::{b1_fixtures, b2_fixtures, b3_fixtures, b4_fixtures};
use crate::workloads::WorkloadId;

/// Result of a single transparent Manager-LLM baseline trial.
#[derive(Debug, Clone)]
pub struct BaselineTrialResult {
    pub wall_time_ms: u64,
    pub routing_tokens: u64,
    pub total_tokens: u64,
    pub cost_usd: f64,
    pub final_output: Value,
}

fn compute_cost_usd(
    prompt_tokens: u64,
    cached_tokens: u64,
    completion_tokens: u64,
    pricing: &CorePricing,
) -> f64 {
    let cached = cached_tokens.min(prompt_tokens);
    let uncached = prompt_tokens.saturating_sub(cached);
    (uncached as f64 / 1_000_000.0) * pricing.input_usd_per_1m
        + (cached as f64 / 1_000_000.0) * pricing.cached_input_usd_per_1m
        + (completion_tokens as f64 / 1_000_000.0) * pricing.output_usd_per_1m
}

fn resolve_mock_mcp_bin() -> Result<String, String> {
    if let Ok(exe) = std::env::current_exe() {
        let candidate = exe.with_file_name("silicore-mock-mcp");
        if candidate.exists() {
            return Ok(candidate.to_string_lossy().into_owned());
        }
    }
    let fallback = PathBuf::from("target/debug/silicore-mock-mcp");
    if fallback.exists() {
        return Ok(fallback.to_string_lossy().into_owned());
    }
    Err("could not locate silicore-mock-mcp binary (run `cargo build --bins` first)".to_owned())
}

async fn start_baseline_mcp(server_id: &str) -> Result<Arc<StdioPeripheralSupervisor>, String> {
    let cmd = resolve_mock_mcp_bin()?;
    let cfg = McpServerConfig {
        server_id: server_id.to_owned(),
        transport: McpTransport::Stdio {
            command: cmd,
            args: vec![],
            env_allowlist: vec![],
            env_secret_refs: Default::default(),
            working_dir: None,
            shutdown_grace_ms: 1500,
        },
        limits: PeripheralLimits {
            max_concurrent_calls: 16,
            requests_per_second: 100.0,
            burst: 40.0,
            default_timeout_ms: 5_000,
            max_response_bytes: 65_536,
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 5,
            window_ms: 30_000,
            cooldown_ms: 15_000,
        },
        tool_policies: Default::default(),
    };
    let sup = StdioPeripheralSupervisor::spawn(cfg, None)
        .map_err(|e| format!("failed to start baseline MCP peripheral: {e}"))?;
    for _ in 0..50 {
        if sup.state() == PeripheralState::Ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if sup.state() != PeripheralState::Ready {
        return Err("baseline MCP peripheral failed to reach READY".to_owned());
    }
    Ok(Arc::new(sup))
}

fn extract_mcp_text(content: &Value) -> String {
    if let Some(arr) = content.get("content").and_then(Value::as_array)
        && let Some(t) = arr
            .first()
            .and_then(|x| x.get("text"))
            .and_then(Value::as_str)
    {
        return t.to_owned();
    }
    if let Some(arr) = content.as_array()
        && let Some(t) = arr
            .first()
            .and_then(|x| x.get("text"))
            .and_then(Value::as_str)
    {
        return t.to_owned();
    }
    content.to_string()
}

fn baseline_tools_for(workload: WorkloadId) -> Vec<Value> {
    match workload {
        WorkloadId::B1 => vec![
            json!({
                "type": "function",
                "function": {
                    "name": "inspect_doc",
                    "description": "Retrieve and inspect a service audit document.",
                    "parameters": { "type": "object", "required": ["doc_id"], "properties": { "doc_id": { "type": "string" } } }
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "aggregate_group",
                    "description": "Aggregate findings and severity counts for a document group ('a' or 'b').",
                    "parameters": { "type": "object", "required": ["group"], "properties": { "group": { "type": "string" } } }
                }
            }),
        ],
        WorkloadId::B2 => vec![
            json!({
                "type": "function",
                "function": {
                    "name": "mcp_echo",
                    "description": "Invoke the slow external MCP echo peripheral.",
                    "parameters": { "type": "object", "required": ["id", "text", "delay_ms"], "properties": { "id": { "type": "string" }, "text": { "type": "string" }, "delay_ms": { "type": "integer" } } }
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "run_extract",
                    "description": "Run a pure-compute extraction step.",
                    "parameters": { "type": "object", "required": ["id", "tag", "score"], "properties": { "id": { "type": "string" }, "tag": { "type": "string" }, "score": { "type": "integer" } } }
                }
            }),
        ],
        WorkloadId::B3 => vec![
            json!({
                "type": "function",
                "function": {
                    "name": "classify_record",
                    "description": "Classify a telemetry record into its domain label.",
                    "parameters": { "type": "object", "required": ["id"], "properties": { "id": { "type": "string" } } }
                }
            }),
            json!({
                "type": "function",
                "function": {
                    "name": "synthesize_cohort",
                    "description": "Synthesize a remediation decision for a cohort.",
                    "parameters": { "type": "object", "required": ["cohort"], "properties": { "cohort": { "type": "string" } } }
                }
            }),
        ],
        WorkloadId::B4 => vec![json!({
            "type": "function",
            "function": {
                "name": "ledger_branch",
                "description": "Execute a branch echo call and record its ledger token.",
                "parameters": { "type": "object", "required": ["branch_id", "echo_token"], "properties": { "branch_id": { "type": "string" }, "echo_token": { "type": "string" } } }
            }
        })],
    }
}

/// Runs a single transparent Manager-LLM baseline trial (`RFC-004 §4.2`).
#[allow(clippy::too_many_arguments)]
pub async fn run_baseline_workload(
    http: &reqwest::Client,
    workload: WorkloadId,
    base_url: &str,
    api_key: Option<&str>,
    reasoning_model: &str,
    reasoning_pricing: &CorePricing,
    mcp_server_id: &str,
    goal: &str,
) -> Result<BaselineTrialResult, String> {
    let needs_mcp = matches!(workload, WorkloadId::B2 | WorkloadId::B4);
    let mcp = if needs_mcp {
        Some(start_baseline_mcp(mcp_server_id).await?)
    } else {
        None
    };

    let b1_docs = b1_fixtures();
    let (_, b2_fast) = b2_fixtures();
    let (b3_records, b3_cohorts) = b3_fixtures();
    let _b4_branches = b4_fixtures();

    let tools = baseline_tools_for(workload);
    let system_prompt = "You are a transparent Manager-LLM orchestrator. Delegate or call tools to gather all required facts, then emit ONLY the final JSON object requested by the user goal.";
    let mut messages = vec![
        json!({ "role": "system", "content": system_prompt }),
        json!({ "role": "user", "content": goal }),
    ];

    let endpoint = format!("{}/chat/completions", base_url.trim_end_matches('/'));
    let start = Instant::now();
    let mut routing_tokens = 0u64;
    let mut total_tokens = 0u64;
    let mut cost_usd = 0.0f64;
    let mut final_output = Value::Null;
    let b2_slots = Arc::new(Semaphore::new(4));

    for _round in 0..32 {
        let body = json!({
            "model": reasoning_model,
            "messages": messages,
            "tools": tools,
            "tool_choice": "auto",
            "temperature": 0.1,
        });
        let mut req = http
            .post(&endpoint)
            .timeout(Duration::from_secs(60))
            .json(&body);
        if let Some(k) = api_key.filter(|s| !s.is_empty()) {
            req = req.bearer_auth(k);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("baseline LLM call failed: {e}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!("baseline LLM HTTP {status}: {text}"));
        }
        let parsed: Value =
            serde_json::from_str(&text).map_err(|e| format!("baseline JSON error: {e}"))?;

        let usage = parsed.get("usage");
        let p_tok = usage
            .and_then(|u| u.get("prompt_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let c_tok = usage
            .and_then(|u| u.get("completion_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let cached_tok = usage
            .and_then(|u| u.get("prompt_tokens_details"))
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let turn_tokens = p_tok + c_tok;
        total_tokens += turn_tokens;
        cost_usd += compute_cost_usd(p_tok, cached_tok, c_tok, reasoning_pricing);

        let message = parsed
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(|c| c.get("message"))
            .cloned()
            .ok_or_else(|| "baseline response missing message".to_owned())?;

        let tool_calls = message
            .get("tool_calls")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        if tool_calls.is_empty() {
            let content = message
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("{}");
            let cleaned = silicore_kernel::llm_adapter::strip_code_fences(content);
            final_output = serde_json::from_str(cleaned).unwrap_or(Value::Null);
            break;
        }

        // All intermediate manager tool-delegation turns count as routing tokens.
        routing_tokens += turn_tokens;
        messages.push(message);

        if workload == WorkloadId::B2 {
            // Blocking 4-slot pool semantics: MCP calls hold their core slot until returning.
            let mut handles = Vec::with_capacity(tool_calls.len());
            for tc in tool_calls {
                let slots = Arc::clone(&b2_slots);
                let mcp_ref = mcp.clone();
                let http_c = http.clone();
                let ep = endpoint.clone();
                let key = api_key.map(str::to_owned);
                let fast_fixtures = b2_fast.clone();
                handles.push(tokio::spawn(async move {
                    let _permit = slots.acquire_owned().await.expect("semaphore open");
                    let cid = tc
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let fname = tc
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let args_str = tc
                        .get("function")
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let args: Value = serde_json::from_str(args_str).unwrap_or_else(|_| json!({}));

                    let result_str = if fname == "mcp_echo" {
                        let id = args.get("id").and_then(Value::as_str).unwrap_or("");
                        let text = args.get("text").and_then(Value::as_str).unwrap_or("");
                        let delay_ms = args.get("delay_ms").and_then(Value::as_u64).unwrap_or(2000);
                        let echoed = if let Some(m) = mcp_ref {
                            match m
                                .call_tool(
                                    "echo",
                                    json!({ "text": text, "delay_ms": delay_ms }),
                                    Duration::from_secs(10),
                                )
                                .await
                            {
                                Ok(out) => extract_mcp_text(&out),
                                Err(_) => String::new(),
                            }
                        } else {
                            text.to_owned()
                        };
                        json!({ "id": id, "echo": echoed }).to_string()
                    } else {
                        let id = args.get("id").and_then(Value::as_str).unwrap_or("");
                        let fixture = fast_fixtures.iter().find(|f| f.id == id);
                        // Execute the same 950ms [B2_FAST] compute delay against the mock/live endpoint.
                        let _ = req_b2_fast(&http_c, &ep, key.as_deref()).await;
                        json!({
                            "id": id,
                            "tag": fixture.map(|f| f.tag.as_str()).unwrap_or(""),
                            "score": fixture.map(|f| f.score).unwrap_or(0),
                        })
                        .to_string()
                    };
                    (cid, result_str)
                }));
            }
            for h in handles {
                let (cid, res) = h.await.map_err(|e| e.to_string())?;
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": cid,
                    "content": res,
                }));
            }
        } else {
            for tc in tool_calls {
                let cid = tc
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let fname = tc
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let args_str = tc
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                let args: Value = serde_json::from_str(args_str).unwrap_or_else(|_| json!({}));

                let result_str = match fname {
                    "inspect_doc" => {
                        let doc_id = args.get("doc_id").and_then(Value::as_str).unwrap_or("");
                        b1_docs
                            .iter()
                            .find(|d| d.id == doc_id)
                            .and_then(|d| serde_json::to_string(d).ok())
                            .unwrap_or_else(|| "{}".to_owned())
                    }
                    "aggregate_group" => {
                        let group = args.get("group").and_then(Value::as_str).unwrap_or("a");
                        let slice = if group == "a" {
                            &b1_docs[..6]
                        } else {
                            &b1_docs[6..]
                        };
                        let total: u64 = slice.iter().map(|d| d.findings_count).sum();
                        let ids: Vec<&str> = slice.iter().map(|d| d.id.as_str()).collect();
                        json!({ "group": group, "audited_ids": ids, "total_findings": total })
                            .to_string()
                    }
                    "classify_record" => {
                        let id = args.get("id").and_then(Value::as_str).unwrap_or("");
                        b3_records
                            .iter()
                            .find(|r| r.id == id)
                            .map(|r| {
                                // Return actual raw record body (identical data silicore reads from L3).
                                json!({
                                    "id": r.id,
                                    "cohort": r.cohort,
                                    "body": r.body,
                                })
                                .to_string()
                            })
                            .unwrap_or_else(|| "{}".to_owned())
                    }
                    "synthesize_cohort" => {
                        let cohort = args.get("cohort").and_then(Value::as_str).unwrap_or("");
                        let dominant_label = b3_records
                            .iter()
                            .find(|r| r.cohort == cohort)
                            .map(|r| r.expected_label.as_str())
                            .unwrap_or("unknown");
                        b3_cohorts
                            .iter()
                            .find(|c| c.cohort == cohort)
                            .map(|c| {
                                json!({
                                    "cohort": c.cohort,
                                    "record_ids": c.record_ids,
                                    "dominant_label": dominant_label,
                                })
                                .to_string()
                            })
                            .unwrap_or_else(|| "{}".to_owned())
                    }
                    "ledger_branch" => {
                        let branch_id = args.get("branch_id").and_then(Value::as_str).unwrap_or("");
                        let token = args.get("echo_token").and_then(Value::as_str).unwrap_or("");
                        let echoed = if let Some(m) = &mcp {
                            match m
                                .call_tool(
                                    "echo",
                                    json!({ "text": token, "delay_ms": 40 }),
                                    Duration::from_secs(5),
                                )
                                .await
                            {
                                Ok(out) => extract_mcp_text(&out),
                                Err(_) => String::new(),
                            }
                        } else {
                            token.to_owned()
                        };
                        json!({ "branch_id": branch_id, "echo": echoed }).to_string()
                    }
                    _ => "{}".to_owned(),
                };
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": cid,
                    "content": result_str,
                }));
            }
        }
    }

    if let Some(m) = mcp {
        let _ = m.shutdown().await;
    }

    let wall_time_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(BaselineTrialResult {
        wall_time_ms,
        routing_tokens,
        total_tokens,
        cost_usd,
        final_output,
    })
}

async fn req_b2_fast(
    http: &reqwest::Client,
    endpoint: &str,
    api_key: Option<&str>,
) -> Result<(), ()> {
    let body = json!({
        "model": "mock-fast-extract",
        "messages": [
            { "role": "system", "content": "Extract tag and score." },
            { "role": "user", "content": "[B2_FAST] extract" }
        ],
        "temperature": 0.0,
    });
    let mut req = http
        .post(endpoint)
        .timeout(Duration::from_secs(10))
        .json(&body);
    if let Some(k) = api_key.filter(|s| !s.is_empty()) {
        req = req.bearer_auth(k);
    }
    let _ = req.send().await.map_err(|_| ())?;
    Ok(())
}
