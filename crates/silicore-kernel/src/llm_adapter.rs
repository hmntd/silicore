use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};
use silicore_mem::{L1Frame, L1ToolSchema, ToolResultEnvelope, ToolResultStatus};
use uuid::Uuid;

use crate::worker::{
    ExecutionErrorCode, McpToolCall, TokenUsage, WorkerExecutionResult, WorkerOutcome,
};

/// Configuration for an OpenAI Chat Completions-compatible worker core.
#[derive(Clone)]
pub struct LlmClientConfig {
    pub base_url: String,
    pub api_key: Option<String>,
    pub model_id: String,
    pub temperature: f32,
    pub strict_json_schema: bool,
    pub request_timeout_ms: u64,
}

impl fmt::Debug for LlmClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LlmClientConfig")
            .field("base_url", &self.base_url)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("model_id", &self.model_id)
            .field("temperature", &self.temperature)
            .field("strict_json_schema", &self.strict_json_schema)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .finish()
    }
}

/// Deterministic bidirectional mapping between `(server, tool)` and OpenAI-safe function names
/// matching `^[a-zA-Z0-9_-]+$`.
#[derive(Debug, Clone, Default)]
pub struct ToolNameMap {
    forward: HashMap<(String, String), String>,
    reverse: HashMap<String, (String, String)>,
}

impl ToolNameMap {
    pub fn from_allowed_tools(allowed_tools: &[L1ToolSchema]) -> Self {
        let mut map = Self::default();
        for tool in allowed_tools {
            map.register(&tool.server, &tool.name);
        }
        map
    }

    fn register(&mut self, server: &str, tool: &str) -> String {
        let key = (server.to_owned(), tool.to_owned());
        if let Some(existing) = self.forward.get(&key) {
            return existing.clone();
        }
        let base = format!(
            "mcp__{}__{}",
            sanitize_fn_segment(server),
            sanitize_fn_segment(tool)
        );
        let mut candidate = base.clone();
        let mut suffix = 2usize;
        while self.reverse.contains_key(&candidate) {
            candidate = format!("{base}_{suffix}");
            suffix += 1;
        }
        self.forward.insert(key.clone(), candidate.clone());
        self.reverse.insert(candidate.clone(), key);
        candidate
    }

    pub fn encode(&self, server: &str, tool: &str) -> Option<&str> {
        self.forward
            .get(&(server.to_owned(), tool.to_owned()))
            .map(String::as_str)
    }

    pub fn decode(&self, encoded: &str) -> Option<&(String, String)> {
        self.reverse.get(encoded)
    }

    /// Converts allowlisted `L1ToolSchema` entries into OpenAI Chat Completions `tools`.
    pub fn to_openai_tools(&self, allowed_tools: &[L1ToolSchema]) -> Vec<Value> {
        allowed_tools
            .iter()
            .filter_map(|t| {
                let encoded = self.encode(&t.server, &t.name)?;
                let mut func = Map::new();
                func.insert("name".to_owned(), Value::String(encoded.to_owned()));
                if let Some(desc) = &t.description {
                    func.insert("description".to_owned(), Value::String(desc.clone()));
                }
                func.insert("parameters".to_owned(), t.input_schema.clone());
                Some(json!({
                    "type": "function",
                    "function": func,
                }))
            })
            .collect()
    }
}

fn sanitize_fn_segment(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Strips optional leading/trailing Markdown code fences (e.g., ```` ```json ... ``` ````).
pub fn strip_code_fences(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(after_open) = trimmed.strip_prefix("```") {
        let after_lang = after_open
            .find('\n')
            .map(|idx| &after_open[idx + 1..])
            .unwrap_or(after_open);
        if let Some(inner) = after_lang.strip_suffix("```") {
            return inner.trim();
        }
    }
    trimmed
}

/// Builds an OpenAI `/v1/chat/completions` JSON request body from an [`L1Frame`].
pub fn build_chat_completion_request(
    frame: &L1Frame,
    cfg: &LlmClientConfig,
    tool_map: &ToolNameMap,
) -> Value {
    let required_keys: Vec<&str> = frame
        .expected_write_versions
        .keys()
        .map(String::as_str)
        .collect();
    let keys_desc = if required_keys.is_empty() {
        "{}".to_owned()
    } else {
        required_keys
            .iter()
            .map(|k| format!("\"{k}\""))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let tool_note = if frame.allowed_tools.is_empty() {
        ""
    } else {
        " You may call the provided tools to gather any needed data before emitting the final JSON object."
    };

    let system_prompt = format!(
        "You are a stateless silicore worker core. When ready to complete the task, respond with ONLY a single valid JSON object whose top-level keys match [{keys_desc}] exactly — no extra keys and no surrounding prose.{tool_note}"
    );

    let mut user_content = frame.instruction.clone();
    for slice in &frame.slices {
        user_content.push_str(&format!(
            "\n\n### Memory Slice: {} (v{})\n{}",
            slice.key, slice.version, slice.content
        ));
    }

    let mut messages = vec![
        json!({ "role": "system", "content": system_prompt }),
        json!({ "role": "user", "content": user_content }),
    ];

    for turn in &frame.continuation {
        let mut assistant_msg = turn.assistant_message.clone();
        // Ensure any `server:tool` function names in replayed assistant messages are OpenAI-safe.
        if let Some(tcs) = assistant_msg
            .get_mut("tool_calls")
            .and_then(Value::as_array_mut)
        {
            for tc in tcs {
                if let Some(name) = tc
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    && let Some((srv, tool)) = name.split_once(':')
                    && let Some(encoded) = tool_map.encode(srv, tool)
                    && let Some(func) = tc.get_mut("function").and_then(Value::as_object_mut)
                {
                    func.insert("name".to_owned(), Value::String(encoded.to_owned()));
                }
            }
        }
        messages.push(assistant_msg);

        for env in &turn.tool_results {
            messages.push(json!({
                "role": "tool",
                "tool_call_id": env.call_id,
                "content": format_tool_result_content(env),
            }));
        }
    }

    let mut body = Map::new();
    body.insert("model".to_owned(), Value::String(cfg.model_id.clone()));
    body.insert("messages".to_owned(), Value::Array(messages));
    body.insert("max_tokens".to_owned(), json!(frame.max_output_tokens));
    body.insert("temperature".to_owned(), json!(cfg.temperature));

    if !frame.allowed_tools.is_empty() {
        let tools = tool_map.to_openai_tools(&frame.allowed_tools);
        body.insert("tools".to_owned(), Value::Array(tools));
        body.insert("tool_choice".to_owned(), Value::String("auto".to_owned()));
    } else if cfg.strict_json_schema {
        body.insert(
            "response_format".to_owned(),
            json!({ "type": "json_object" }),
        );
    }

    Value::Object(body)
}

fn format_tool_result_content(env: &ToolResultEnvelope) -> String {
    let base = match &env.content {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    if env.status == ToolResultStatus::Error {
        let code = env.error_code.as_deref().unwrap_or("ERR_MCP_TOOL_ERROR");
        format!("[{code}] {base}")
    } else {
        base
    }
}

/// Executes an [`L1Frame`] against `{base_url}/chat/completions` and normalizes the response
/// into a [`WorkerExecutionResult`].
pub async fn execute_l1_frame(
    http: &reqwest::Client,
    cfg: &LlmClientConfig,
    worker_id: Uuid,
    frame: &L1Frame,
) -> WorkerExecutionResult {
    let tool_map = ToolNameMap::from_allowed_tools(&frame.allowed_tools);
    let body = build_chat_completion_request(frame, cfg, &tool_map);
    let url = format!("{}/chat/completions", cfg.base_url.trim_end_matches('/'));

    let mut req = http
        .post(&url)
        .timeout(Duration::from_millis(cfg.request_timeout_ms))
        .json(&body);
    if let Some(key) = cfg.api_key.as_deref().filter(|k| !k.is_empty()) {
        req = req.bearer_auth(key);
    }

    let start = Instant::now();
    let resp = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            let latency_ms = elapsed_ms(start);
            return WorkerExecutionResult {
                job_id: frame.job_id,
                task_id: frame.task_id.clone(),
                worker_id,
                attempt: frame.attempt,
                usage: TokenUsage {
                    prompt_tokens: 0,
                    cached_tokens: 0,
                    completion_tokens: 0,
                    latency_ms,
                },
                outcome: WorkerOutcome::ExecutionError {
                    error_code: ExecutionErrorCode::UpstreamTimeout,
                    message: format!("HTTP transport error: {}", sanitize_http_error(&err)),
                    retryable: true,
                },
            };
        }
    };

    let status = resp.status();
    let latency_ms = elapsed_ms(start);
    let raw_body = resp.text().await.unwrap_or_default();

    if !status.is_success() {
        return WorkerExecutionResult {
            job_id: frame.job_id,
            task_id: frame.task_id.clone(),
            worker_id,
            attempt: frame.attempt,
            usage: TokenUsage {
                prompt_tokens: 0,
                cached_tokens: 0,
                completion_tokens: 0,
                latency_ms,
            },
            outcome: classify_http_error(status, &raw_body),
        };
    }

    let parsed: Value = match serde_json::from_str(&raw_body) {
        Ok(v) => v,
        Err(err) => {
            return WorkerExecutionResult {
                job_id: frame.job_id,
                task_id: frame.task_id.clone(),
                worker_id,
                attempt: frame.attempt,
                usage: TokenUsage {
                    prompt_tokens: 0,
                    cached_tokens: 0,
                    completion_tokens: 0,
                    latency_ms,
                },
                outcome: WorkerOutcome::ExecutionError {
                    error_code: ExecutionErrorCode::SchemaViolation,
                    message: format!("invalid JSON response from LLM endpoint: {err}"),
                    retryable: true,
                },
            };
        }
    };

    let usage = parse_token_usage(&parsed, latency_ms);
    let outcome = parse_completion_outcome(&parsed, frame, &tool_map);

    WorkerExecutionResult {
        job_id: frame.job_id,
        task_id: frame.task_id.clone(),
        worker_id,
        attempt: frame.attempt,
        usage,
        outcome,
    }
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn sanitize_http_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "request timed out".to_owned()
    } else if err.is_connect() {
        "connection failed".to_owned()
    } else if let Some(st) = err.status() {
        format!("HTTP {st}")
    } else {
        "upstream request failed".to_owned()
    }
}

pub fn classify_http_error(status: reqwest::StatusCode, raw_body: &str) -> WorkerOutcome {
    let snippet: String = raw_body.chars().take(300).collect();
    let lower = raw_body.to_ascii_lowercase();

    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::RateLimited,
            message: format!("HTTP 429 rate limited: {snippet}"),
            retryable: true,
        };
    }

    if status == reqwest::StatusCode::REQUEST_TIMEOUT
        || status == reqwest::StatusCode::GATEWAY_TIMEOUT
        || status.is_server_error()
    {
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::UpstreamTimeout,
            message: format!("HTTP {status}: {snippet}"),
            retryable: true,
        };
    }

    if status == reqwest::StatusCode::BAD_REQUEST
        && (lower.contains("context length")
            || lower.contains("maximum context")
            || lower.contains("token limit")
            || lower.contains("too many tokens"))
    {
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::ContextOverflow,
            message: format!("HTTP 400 context overflow: {snippet}"),
            retryable: false,
        };
    }

    WorkerOutcome::ExecutionError {
        error_code: ExecutionErrorCode::SchemaViolation,
        message: format!("HTTP {status}: {snippet}"),
        retryable: false,
    }
}

pub fn parse_token_usage(resp: &Value, latency_ms: u64) -> TokenUsage {
    let usage = resp.get("usage");
    let prompt_tokens = usage
        .and_then(|u| u.get("prompt_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let completion_tokens = usage
        .and_then(|u| u.get("completion_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached_tokens = usage
        .and_then(|u| u.get("prompt_tokens_details"))
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(prompt_tokens);

    TokenUsage {
        prompt_tokens,
        cached_tokens,
        completion_tokens,
        latency_ms,
    }
}

fn parse_completion_outcome(
    resp: &Value,
    frame: &L1Frame,
    tool_map: &ToolNameMap,
) -> WorkerOutcome {
    let Some(choice) = resp
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|c| c.first())
    else {
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::SchemaViolation,
            message: "response missing choices[0]".to_owned(),
            retryable: true,
        };
    };

    let finish_reason = choice.get("finish_reason").and_then(Value::as_str);
    let Some(message) = choice.get("message").and_then(Value::as_object) else {
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::SchemaViolation,
            message: "response missing choices[0].message".to_owned(),
            retryable: true,
        };
    };

    if finish_reason == Some("content_filter")
        || message.get("refusal").is_some_and(|v| !v.is_null())
    {
        let detail = message
            .get("refusal")
            .and_then(Value::as_str)
            .unwrap_or("content filtered");
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::ModelRefusal,
            message: detail.to_owned(),
            retryable: true,
        };
    }

    if let Some(raw_calls) = message.get("tool_calls").and_then(Value::as_array)
        && !raw_calls.is_empty()
    {
        let mut tool_calls = Vec::with_capacity(raw_calls.len());
        for raw_tc in raw_calls {
            let call_id = match raw_tc.get("id").and_then(Value::as_str) {
                Some(id) if !id.is_empty() => id.to_owned(),
                _ => {
                    return WorkerOutcome::ExecutionError {
                        error_code: ExecutionErrorCode::SchemaViolation,
                        message: "tool_call missing non-empty id".to_owned(),
                        retryable: true,
                    };
                }
            };
            let func = raw_tc.get("function");
            let encoded_name = match func.and_then(|f| f.get("name")).and_then(Value::as_str) {
                Some(n) => n,
                None => {
                    return WorkerOutcome::ExecutionError {
                        error_code: ExecutionErrorCode::SchemaViolation,
                        message: format!("tool_call {call_id} missing function.name"),
                        retryable: true,
                    };
                }
            };
            let Some((server, tool)) = tool_map.decode(encoded_name) else {
                return WorkerOutcome::ExecutionError {
                    error_code: ExecutionErrorCode::SchemaViolation,
                    message: format!("model invoked unknown tool {encoded_name:?}"),
                    retryable: true,
                };
            };
            let args_value: Value = match func.and_then(|f| f.get("arguments")) {
                Some(Value::String(s)) => match serde_json::from_str(s) {
                    Ok(v) => v,
                    Err(err) => {
                        return WorkerOutcome::ExecutionError {
                            error_code: ExecutionErrorCode::SchemaViolation,
                            message: format!(
                                "invalid JSON in function.arguments for {encoded_name}: {err}"
                            ),
                            retryable: true,
                        };
                    }
                },
                Some(Value::Object(obj)) => Value::Object(obj.clone()),
                _ => json!({}),
            };
            let Value::Object(arguments) = args_value else {
                return WorkerOutcome::ExecutionError {
                    error_code: ExecutionErrorCode::SchemaViolation,
                    message: format!("function.arguments for {encoded_name} must be a JSON object"),
                    retryable: true,
                };
            };
            tool_calls.push(McpToolCall {
                call_id,
                server: server.clone(),
                tool: tool.clone(),
                arguments,
            });
        }

        return WorkerOutcome::McpToolCall {
            assistant_message: message.clone(),
            tool_calls,
        };
    }

    let raw_content = match message.get("content").and_then(Value::as_str) {
        Some(c) => c,
        None => {
            return WorkerOutcome::ExecutionError {
                error_code: ExecutionErrorCode::SchemaViolation,
                message: "choices[0].message.content missing or non-string".to_owned(),
                retryable: true,
            };
        }
    };

    let cleaned = strip_code_fences(raw_content);
    let artifacts: BTreeMap<String, Value> = match serde_json::from_str(cleaned) {
        Ok(map) => map,
        Err(err) => {
            return WorkerOutcome::ExecutionError {
                error_code: ExecutionErrorCode::SchemaViolation,
                message: format!("final output is not a valid JSON object: {err}"),
                retryable: true,
            };
        }
    };

    let expected_keys: HashSet<&str> = frame
        .expected_write_versions
        .keys()
        .map(String::as_str)
        .collect();
    let actual_keys: HashSet<&str> = artifacts.keys().map(String::as_str).collect();
    if expected_keys != actual_keys {
        return WorkerOutcome::ExecutionError {
            error_code: ExecutionErrorCode::SchemaViolation,
            message: format!(
                "output keys mismatch: expected {expected_keys:?}, got {actual_keys:?}"
            ),
            retryable: true,
        };
    }

    WorkerOutcome::FinalOutput { artifacts }
}
