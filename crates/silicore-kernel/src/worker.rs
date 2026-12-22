use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use silicore_dag::CapabilityClass;
use thiserror::Error;
use uuid::Uuid;

/// Per-million-token pricing table registered by a worker core (`RFC-002 §2.1`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorePricing {
    pub input_usd_per_1m: f64,
    pub cached_input_usd_per_1m: f64,
    pub output_usd_per_1m: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupportedFeatures {
    pub strict_json_schema: bool,
    pub tool_calling: bool,
    pub prompt_caching: bool,
}

/// Core pool registration payload (`POST /v1/cores/register`, `RFC-002 §2.1`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreRegistration {
    pub worker_id: Uuid,
    pub capability: CapabilityClass,
    pub provider: String,
    pub model_id: String,
    pub max_concurrent_threads: u16,
    pub max_l1_tokens: u32,
    pub reserved_output_tokens: u32,
    pub pricing: CorePricing,
    pub supported_features: SupportedFeatures,
}

#[derive(Debug, Clone, PartialEq, Error)]
pub enum CoreRegistrationError {
    #[error("field {0} must not be empty")]
    EmptyField(&'static str),

    #[error("max_concurrent_threads must be in 1..=256, got {0}")]
    InvalidThreadCount(u16),

    #[error(
        "L1 context headroom (max_l1_tokens - reserved_output_tokens) must be >= 2048, got {0}"
    )]
    InsufficientL1Headroom(i64),

    #[error("pricing.{field} must be a non-negative finite number, got {value}")]
    InvalidPricing { field: &'static str, value: f64 },
}

impl CoreRegistration {
    /// Enforces all registration invariants from `RFC-002 §2.2`.
    pub fn validate(&self) -> Result<(), CoreRegistrationError> {
        if self.provider.is_empty() {
            return Err(CoreRegistrationError::EmptyField("provider"));
        }
        if self.model_id.is_empty() {
            return Err(CoreRegistrationError::EmptyField("model_id"));
        }
        if !(1..=256).contains(&self.max_concurrent_threads) {
            return Err(CoreRegistrationError::InvalidThreadCount(
                self.max_concurrent_threads,
            ));
        }

        let headroom = i64::from(self.max_l1_tokens) - i64::from(self.reserved_output_tokens);
        if headroom < 2048 {
            return Err(CoreRegistrationError::InsufficientL1Headroom(headroom));
        }

        for (field, value) in [
            ("input_usd_per_1m", self.pricing.input_usd_per_1m),
            (
                "cached_input_usd_per_1m",
                self.pricing.cached_input_usd_per_1m,
            ),
            ("output_usd_per_1m", self.pricing.output_usd_per_1m),
        ] {
            if !value.is_finite() || value < 0.0 {
                return Err(CoreRegistrationError::InvalidPricing { field, value });
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreHealth {
    pub upstream_error_rate_1m: f64,
    pub avg_ttft_ms: u64,
}

/// Worker core heartbeat payload (`POST /v1/cores/{worker_id}/heartbeat`, `RFC-002 §3.1`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreHeartbeat {
    pub worker_id: Uuid,
    pub timestamp_ms: u64,
    pub active_threads: u16,
    pub drain_mode: bool,
    pub health: CoreHealth,
}

/// Exact token and latency accounting used by the kernel budget gate (`RFC-002 §5.1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenUsage {
    pub prompt_tokens: u64,
    pub cached_tokens: u64,
    pub completion_tokens: u64,
    pub latency_ms: u64,
}

impl TokenUsage {
    /// Computes exact turn spend in USD per `RFC-002 §5.2`:
    /// `((prompt - cached) * P_in + cached * P_cached + completion * P_out) / 1_000_000`.
    pub fn cost_usd(&self, pricing: &CorePricing) -> f64 {
        let uncached_prompt = self.prompt_tokens.saturating_sub(self.cached_tokens) as f64;
        let cached = self.cached_tokens as f64;
        let completion = self.completion_tokens as f64;
        (uncached_prompt * pricing.input_usd_per_1m
            + cached * pricing.cached_input_usd_per_1m
            + completion * pricing.output_usd_per_1m)
            / 1_000_000.0
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpToolCall {
    pub call_id: String,
    pub server: String,
    pub tool: String,
    pub arguments: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionErrorCode {
    RateLimited,
    ContextOverflow,
    SchemaViolation,
    UpstreamTimeout,
    ModelRefusal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum WorkerOutcome {
    FinalOutput {
        artifacts: BTreeMap<String, Value>,
    },
    McpToolCall {
        assistant_message: Map<String, Value>,
        tool_calls: Vec<McpToolCall>,
    },
    ExecutionError {
        error_code: ExecutionErrorCode,
        message: String,
        retryable: bool,
    },
}

/// Normalized execution result envelope matching `schemas/worker-result.schema.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerExecutionResult {
    pub job_id: Uuid,
    pub task_id: String,
    pub worker_id: Uuid,
    pub attempt: u32,
    pub usage: TokenUsage,
    pub outcome: WorkerOutcome,
}
