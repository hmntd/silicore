use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{Value, json};
use silicore_dag::{TaskDag, validate_dag};
use thiserror::Error;
use uuid::Uuid;

use crate::llm_adapter::strip_code_fences;

/// Embedded canonical `TaskDag` JSON Schema (`schemas/task-dag.schema.json`).
pub const TASK_DAG_SCHEMA_JSON: &str = include_str!("../../../schemas/task-dag.schema.json");

#[derive(Clone)]
pub struct PlannerConfig {
    pub goal: String,
    pub kernel_url: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub model_id: String,
    pub max_tokens: u64,
    pub max_wall_time_ms: u64,
    pub max_cost_usd: f64,
    pub initial_context: BTreeMap<String, Value>,
    pub skip_discovery: bool,
    pub request_timeout_ms: u64,
}

#[derive(Debug, Clone)]
pub struct PlannerOutput {
    pub dag: TaskDag,
    pub planner_tokens: u64,
    pub prompt_tokens: u64,
    pub cached_tokens: u64,
    pub completion_tokens: u64,
    pub attempts: u8,
}

#[derive(Debug, Error)]
pub enum PlannerError {
    #[error("planner HTTP request failed: {0}")]
    Http(String),

    #[error("planner returned empty or invalid response: {0}")]
    EmptyResponse(String),

    #[error("DAG validation failed after {attempts} attempt(s): {last_error}")]
    ValidationFailed { attempts: u8, last_error: String },

    #[error("kernel job submission failed: {0}")]
    KernelSubmitFailed(String),
}

async fn discover_runtime_context(http: &reqwest::Client, kernel_url: &str) -> String {
    let base = kernel_url.trim_end_matches('/');
    let mut sections = Vec::new();

    if let Ok(resp) = http
        .get(format!("{base}/v1/cores"))
        .timeout(Duration::from_secs(3))
        .send()
        .await
        && resp.status().is_success()
        && let Ok(cores) = resp.json::<Value>().await
    {
        sections.push(format!(
            "Available worker pools (`GET /v1/cores`):\n{cores}"
        ));
    }

    if let Ok(resp) = http
        .get(format!("{base}/v1/mcp/servers"))
        .timeout(Duration::from_secs(3))
        .send()
        .await
        && resp.status().is_success()
        && let Ok(servers) = resp.json::<Value>().await
    {
        sections.push(format!(
            "Registered MCP peripherals (`GET /v1/mcp/servers`):\n{servers}"
        ));
    }

    if sections.is_empty() {
        "No live discovery data available; use standard capability classes (reasoning, fast_extract, code_gen, mcp_io, local_embed).".to_owned()
    } else {
        sections.join("\n\n")
    }
}

fn validate_dag_json_and_graph(
    validator: &jsonschema::Validator,
    raw_content: &str,
    default_job_id: Uuid,
    initial_context: &BTreeMap<String, Value>,
) -> Result<TaskDag, String> {
    let cleaned = strip_code_fences(raw_content);
    let mut value: Value =
        serde_json::from_str(cleaned).map_err(|e| format!("invalid JSON: {e}"))?;

    if let Some(obj) = value.as_object_mut() {
        obj.entry("job_id".to_owned())
            .or_insert_with(|| Value::String(default_job_id.to_string()));
        if !initial_context.is_empty() {
            let ctx = obj
                .entry("initial_context".to_owned())
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            if let Some(ctx_map) = ctx.as_object_mut() {
                for (k, v) in initial_context {
                    ctx_map.insert(k.clone(), v.clone());
                }
            }
        }
    }

    let schema_errors: Vec<String> = validator
        .iter_errors(&value)
        .map(|err| {
            let ptr = err.instance_path.as_str();
            let path = if ptr.is_empty() { "/" } else { ptr };
            format!("{path}: {err}")
        })
        .collect();
    if !schema_errors.is_empty() {
        return Err(format!(
            "JSON Schema validation errors: {}",
            schema_errors.join("; ")
        ));
    }

    let dag: TaskDag = serde_json::from_value(value)
        .map_err(|e| format!("TaskDag deserialization failed: {e}"))?;
    validate_dag(&dag).map_err(|e| format!("DAG graph validation failed: {e}"))?;
    Ok(dag)
}

async fn call_planner_llm(
    http: &reqwest::Client,
    cfg: &PlannerConfig,
    messages: &[Value],
) -> Result<(String, u64, u64, u64), PlannerError> {
    let url = format!("{}/chat/completions", cfg.base_url.trim_end_matches('/'));
    let body = json!({
        "model": cfg.model_id,
        "messages": messages,
        "temperature": 0.1,
        "response_format": { "type": "json_object" },
    });

    let mut req = http
        .post(&url)
        .timeout(Duration::from_millis(cfg.request_timeout_ms))
        .json(&body);
    if let Some(key) = cfg.api_key.as_deref().filter(|k| !k.is_empty()) {
        req = req.bearer_auth(key);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| PlannerError::Http(e.to_string()))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let snippet: String = text.chars().take(400).collect();
        return Err(PlannerError::Http(format!("HTTP {status}: {snippet}")));
    }

    let parsed: Value = serde_json::from_str(&text)
        .map_err(|e| PlannerError::EmptyResponse(format!("invalid JSON envelope: {e}")))?;
    let content = parsed
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|c| c.first())
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("content"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            PlannerError::EmptyResponse("missing choices[0].message.content".to_owned())
        })?
        .to_owned();

    let usage = parsed.get("usage");
    let mut prompt_tokens = usage
        .and_then(|u| u.get("prompt_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let completion_tokens = usage
        .and_then(|u| u.get("completion_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if prompt_tokens == 0
        && completion_tokens == 0
        && let Some(total) = usage
            .and_then(|u| u.get("total_tokens"))
            .and_then(Value::as_u64)
    {
        prompt_tokens = total;
    }
    let cached_tokens = usage
        .and_then(|u| u.get("prompt_tokens_details"))
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(prompt_tokens);

    Ok((content, prompt_tokens, cached_tokens, completion_tokens))
}

/// Compiles a natural-language goal into a validated [`TaskDag`] with at most 1 repair retry.
pub async fn compile_dag(
    http: &reqwest::Client,
    cfg: &PlannerConfig,
) -> Result<PlannerOutput, PlannerError> {
    let schema_val: Value = serde_json::from_str(TASK_DAG_SCHEMA_JSON)
        .map_err(|e| PlannerError::EmptyResponse(format!("embedded schema invalid: {e}")))?;
    let validator = jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&schema_val)
        .map_err(|e| PlannerError::EmptyResponse(format!("schema compile error: {e}")))?;

    let job_id = Uuid::now_v7();
    let discovery = if cfg.skip_discovery {
        "Runtime discovery skipped.".to_owned()
    } else {
        discover_runtime_context(http, &cfg.kernel_url).await
    };

    let system_prompt = format!(
        "You are the one-shot DAG planner for silicore. Output ONLY a single valid JSON object conforming strictly to SilicoreTaskDAG.\n\
         Rules:\n\
         - Use exact job_id \"{job_id}\".\n\
         - Use global_budget: {{\"max_tokens\": {}, \"max_wall_time_ms\": {}, \"max_cost_usd\": {}}}.\n\
         - Ensure strict acyclicity (zero cycles in depends_on).\n\
         - Every required memory_reads[].key must be produced by an upstream ancestor's memory_writes or initial_context.\n\
         - Grant minimal mcp_permissions in server:tool format.\n\
         - Do not include markdown fences or commentary.\n\n\
         {discovery}\n\n\
         JSON Schema:\n{TASK_DAG_SCHEMA_JSON}",
        cfg.max_tokens, cfg.max_wall_time_ms, cfg.max_cost_usd
    );

    let mut user_prompt = format!("Goal: {}", cfg.goal);
    if !cfg.initial_context.is_empty() {
        let keys: Vec<&str> = cfg.initial_context.keys().map(String::as_str).collect();
        user_prompt.push_str(&format!("\nAvailable initial_context keys: {keys:?}"));
    }

    let mut messages = vec![
        json!({ "role": "system", "content": system_prompt }),
        json!({ "role": "user", "content": user_prompt }),
    ];

    let mut total_prompt = 0u64;
    let mut total_cached = 0u64;
    let mut total_completion = 0u64;
    let (raw_1, p1, cch1, c1) = call_planner_llm(http, cfg, &messages).await?;
    total_prompt += p1;
    total_cached += cch1;
    total_completion += c1;

    match validate_dag_json_and_graph(&validator, &raw_1, job_id, &cfg.initial_context) {
        Ok(dag) => Ok(PlannerOutput {
            dag,
            planner_tokens: total_prompt + total_completion,
            prompt_tokens: total_prompt,
            cached_tokens: total_cached,
            completion_tokens: total_completion,
            attempts: 1,
        }),
        Err(first_err) => {
            // Single deterministic repair retry with exact validation error details.
            messages.push(json!({ "role": "assistant", "content": raw_1 }));
            messages.push(json!({
                "role": "user",
                "content": format!(
                    "The previous JSON was invalid:\n{first_err}\n\nReturn ONLY a corrected SilicoreTaskDAG JSON object."
                ),
            }));

            let (raw_2, p2, cch2, c2) = call_planner_llm(http, cfg, &messages).await?;
            total_prompt += p2;
            total_cached += cch2;
            total_completion += c2;

            match validate_dag_json_and_graph(&validator, &raw_2, job_id, &cfg.initial_context) {
                Ok(dag) => Ok(PlannerOutput {
                    dag,
                    planner_tokens: total_prompt + total_completion,
                    prompt_tokens: total_prompt,
                    cached_tokens: total_cached,
                    completion_tokens: total_completion,
                    attempts: 2,
                }),
                Err(second_err) => Err(PlannerError::ValidationFailed {
                    attempts: 2,
                    last_error: second_err,
                }),
            }
        }
    }
}

/// Submits a validated [`TaskDag`] to `POST /v1/jobs`.
pub async fn submit_dag(
    http: &reqwest::Client,
    kernel_url: &str,
    dag: &TaskDag,
) -> Result<Value, PlannerError> {
    let url = format!("{}/v1/jobs", kernel_url.trim_end_matches('/'));
    let resp = http
        .post(&url)
        .json(dag)
        .send()
        .await
        .map_err(|e| PlannerError::KernelSubmitFailed(e.to_string()))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(PlannerError::KernelSubmitFailed(format!(
            "HTTP {status}: {body}"
        )));
    }
    serde_json::from_str(&body)
        .map_err(|e| PlannerError::KernelSubmitFailed(format!("invalid response JSON: {e}")))
}
