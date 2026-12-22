use std::collections::{BTreeMap, HashSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Atomic Redis Lua distributed token bucket script (`RFC-003 §3.2`).
pub const TOKEN_BUCKET_LUA: &str = r#"-- KEYS[1]: silicore:mcp:ratelimit:{server_id}
-- ARGV[1]: now_ms (u64)
-- ARGV[2]: rate_per_sec (f64)
-- ARGV[3]: burst_capacity (f64)
-- ARGV[4]: cost (f64, usually 1.0)

local data = redis.call("HMGET", KEYS[1], "tokens", "last_refill_ms")
local tokens = tonumber(data[1])
local last_ms = tonumber(data[2])
local now_ms = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

if not tokens or not last_ms then
    tokens = burst
    last_ms = now_ms
else
    local elapsed_sec = math.max(0, (now_ms - last_ms) / 1000.0)
    tokens = math.min(burst, tokens + (elapsed_sec * rate))
end

if tokens < cost then
    local wait_ms = math.ceil(((cost - tokens) / rate) * 1000.0)
    return { 0, wait_ms } -- THROTTLED: retry after wait_ms
end

tokens = tokens - cost
redis.call("HSET", KEYS[1], "tokens", tokens, "last_refill_ms", now_ms)
redis.call("PEXPIRE", KEYS[1], 60000)

return { 1, 0 } -- PERMITTED"#;

/// MCP peripheral lifecycle state machine (`RFC-003 §2.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PeripheralState {
    Disconnected,
    Initializing,
    Ready,
    Degraded,
    CircuitOpen,
    HalfOpen,
    Backoff,
    Draining,
    Stopped,
}

impl PeripheralState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disconnected => "DISCONNECTED",
            Self::Initializing => "INITIALIZING",
            Self::Ready => "READY",
            Self::Degraded => "DEGRADED",
            Self::CircuitOpen => "CIRCUIT_OPEN",
            Self::HalfOpen => "HALF_OPEN",
            Self::Backoff => "BACKOFF",
            Self::Draining => "DRAINING",
            Self::Stopped => "STOPPED",
        }
    }
}

impl fmt::Display for PeripheralState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn default_max_io_rounds() -> u8 {
    8
}

fn default_spill_preview_bytes() -> u32 {
    4096
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BusDefaults {
    #[serde(default = "default_max_io_rounds")]
    pub max_io_rounds: u8,
    #[serde(default = "default_spill_preview_bytes")]
    pub spill_preview_bytes: u32,
}

impl Default for BusDefaults {
    fn default() -> Self {
        Self {
            max_io_rounds: default_max_io_rounds(),
            spill_preview_bytes: default_spill_preview_bytes(),
        }
    }
}

fn default_shutdown_grace_ms() -> u64 {
    3000
}

fn default_connect_timeout_ms() -> u64 {
    3000
}

fn default_heartbeat_timeout_ms() -> u64 {
    30_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum McpTransport {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env_allowlist: Vec<String>,
        #[serde(default)]
        env_secret_refs: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        working_dir: Option<String>,
        #[serde(default = "default_shutdown_grace_ms")]
        shutdown_grace_ms: u64,
    },
    Sse {
        endpoint_url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        headers_secret_ref: Option<String>,
        #[serde(default = "default_connect_timeout_ms")]
        connect_timeout_ms: u64,
        #[serde(default = "default_heartbeat_timeout_ms")]
        heartbeat_timeout_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeripheralLimits {
    pub max_concurrent_calls: u16,
    pub requests_per_second: f64,
    pub burst: f64,
    pub default_timeout_ms: u64,
    pub max_response_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u16,
    pub window_ms: u64,
    pub cooldown_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolPolicy {
    #[serde(default)]
    pub requires_explicit_grant: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerConfig {
    pub server_id: String,
    pub transport: McpTransport,
    pub limits: PeripheralLimits,
    pub circuit_breaker: CircuitBreakerConfig,
    #[serde(default)]
    pub tool_policies: BTreeMap<String, ToolPolicy>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpBusConfig {
    #[serde(default)]
    pub bus_defaults: BusDefaults,
    pub servers: Vec<McpServerConfig>,
}

#[derive(Debug, Clone, PartialEq, Error)]
pub enum McpConfigError {
    #[error("MCP bus config must declare at least one server")]
    EmptyServers,

    #[error("duplicate server_id: {0:?}")]
    DuplicateServerId(String),

    #[error("invalid identifier for {field}: {value:?}")]
    InvalidIdentifier { field: &'static str, value: String },

    #[error(
        "invalid secret reference for {field}: {value:?} (must match ^(env|file|vault):[A-Za-z0-9_./-]+$)"
    )]
    InvalidSecretRef { field: &'static str, value: String },

    #[error("duplicate entry {value:?} in {field} for server {server_id:?}")]
    DuplicateEntry {
        server_id: String,
        field: &'static str,
        value: String,
    },

    #[error("invalid field {field} for server {server_id:?}: {reason}")]
    InvalidField {
        server_id: String,
        field: &'static str,
        reason: String,
    },
}

/// Matches `^[a-z0-9_-]+$`.
fn is_valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// Matches `^[A-Za-z_][A-Za-z0-9_]*$`.
fn is_valid_env_var(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Matches `^(env|file|vault):[A-Za-z0-9_./-]+$`.
pub fn is_valid_secret_ref(s: &str) -> bool {
    let Some((scheme, path)) = s.split_once(':') else {
        return false;
    };
    matches!(scheme, "env" | "file" | "vault")
        && !path.is_empty()
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'/' || b == b'-')
}

fn is_valid_http_url(url: &str) -> bool {
    let rest = if let Some(r) = url.strip_prefix("https://") {
        r
    } else if let Some(r) = url.strip_prefix("http://") {
        r
    } else {
        return false;
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    !host.is_empty() && !host.contains(char::is_whitespace)
}

/// Validates an `McpBusConfig` against `RFC-003` and `mcp-bus-config.schema.json`.
pub fn validate_bus_config(config: &McpBusConfig) -> Result<(), McpConfigError> {
    if !(1..=32).contains(&config.bus_defaults.max_io_rounds) {
        return Err(McpConfigError::InvalidField {
            server_id: "<bus_defaults>".to_owned(),
            field: "max_io_rounds",
            reason: format!(
                "must be in 1..=32, got {}",
                config.bus_defaults.max_io_rounds
            ),
        });
    }
    if !(512..=16_384).contains(&config.bus_defaults.spill_preview_bytes) {
        return Err(McpConfigError::InvalidField {
            server_id: "<bus_defaults>".to_owned(),
            field: "spill_preview_bytes",
            reason: format!(
                "must be in 512..=16384, got {}",
                config.bus_defaults.spill_preview_bytes
            ),
        });
    }

    if config.servers.is_empty() {
        return Err(McpConfigError::EmptyServers);
    }

    let mut seen_ids = HashSet::with_capacity(config.servers.len());
    for server in &config.servers {
        if !is_valid_id(&server.server_id) {
            return Err(McpConfigError::InvalidIdentifier {
                field: "server_id",
                value: server.server_id.clone(),
            });
        }
        if !seen_ids.insert(server.server_id.as_str()) {
            return Err(McpConfigError::DuplicateServerId(server.server_id.clone()));
        }

        match &server.transport {
            McpTransport::Stdio {
                command,
                env_allowlist,
                env_secret_refs,
                working_dir,
                shutdown_grace_ms,
                ..
            } => {
                if command.is_empty() {
                    return Err(McpConfigError::InvalidField {
                        server_id: server.server_id.clone(),
                        field: "transport.command",
                        reason: "must not be empty".to_owned(),
                    });
                }
                if let Some(dir) = working_dir
                    && dir.is_empty()
                {
                    return Err(McpConfigError::InvalidField {
                        server_id: server.server_id.clone(),
                        field: "transport.working_dir",
                        reason: "must not be empty".to_owned(),
                    });
                }
                if !(500..=30_000).contains(shutdown_grace_ms) {
                    return Err(McpConfigError::InvalidField {
                        server_id: server.server_id.clone(),
                        field: "transport.shutdown_grace_ms",
                        reason: format!("must be in 500..=30000, got {shutdown_grace_ms}"),
                    });
                }
                let mut seen_env = HashSet::with_capacity(env_allowlist.len());
                for var in env_allowlist {
                    if !is_valid_env_var(var) {
                        return Err(McpConfigError::InvalidIdentifier {
                            field: "transport.env_allowlist",
                            value: var.clone(),
                        });
                    }
                    if !seen_env.insert(var.as_str()) {
                        return Err(McpConfigError::DuplicateEntry {
                            server_id: server.server_id.clone(),
                            field: "transport.env_allowlist",
                            value: var.clone(),
                        });
                    }
                }
                for (var, secret_ref) in env_secret_refs {
                    if !is_valid_env_var(var) {
                        return Err(McpConfigError::InvalidIdentifier {
                            field: "transport.env_secret_refs",
                            value: var.clone(),
                        });
                    }
                    if !is_valid_secret_ref(secret_ref) {
                        return Err(McpConfigError::InvalidSecretRef {
                            field: "transport.env_secret_refs",
                            value: secret_ref.clone(),
                        });
                    }
                }
            }
            McpTransport::Sse {
                endpoint_url,
                headers_secret_ref,
                connect_timeout_ms,
                heartbeat_timeout_ms,
            } => {
                if !is_valid_http_url(endpoint_url) {
                    return Err(McpConfigError::InvalidField {
                        server_id: server.server_id.clone(),
                        field: "transport.endpoint_url",
                        reason: format!("must be an http(s) URL, got {endpoint_url:?}"),
                    });
                }
                if let Some(secret_ref) = headers_secret_ref
                    && !is_valid_secret_ref(secret_ref)
                {
                    return Err(McpConfigError::InvalidSecretRef {
                        field: "transport.headers_secret_ref",
                        value: secret_ref.clone(),
                    });
                }
                if !(250..=30_000).contains(connect_timeout_ms) {
                    return Err(McpConfigError::InvalidField {
                        server_id: server.server_id.clone(),
                        field: "transport.connect_timeout_ms",
                        reason: format!("must be in 250..=30000, got {connect_timeout_ms}"),
                    });
                }
                if !(1000..=300_000).contains(heartbeat_timeout_ms) {
                    return Err(McpConfigError::InvalidField {
                        server_id: server.server_id.clone(),
                        field: "transport.heartbeat_timeout_ms",
                        reason: format!("must be in 1000..=300000, got {heartbeat_timeout_ms}"),
                    });
                }
            }
        }

        let limits = &server.limits;
        if !(1..=1024).contains(&limits.max_concurrent_calls) {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "limits.max_concurrent_calls",
                reason: format!("must be in 1..=1024, got {}", limits.max_concurrent_calls),
            });
        }
        if !limits.requests_per_second.is_finite() || limits.requests_per_second <= 0.0 {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "limits.requests_per_second",
                reason: format!(
                    "must be a finite number > 0, got {}",
                    limits.requests_per_second
                ),
            });
        }
        if !limits.burst.is_finite() || limits.burst < 1.0 {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "limits.burst",
                reason: format!("must be a finite number >= 1, got {}", limits.burst),
            });
        }
        if !(100..=300_000).contains(&limits.default_timeout_ms) {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "limits.default_timeout_ms",
                reason: format!("must be in 100..=300000, got {}", limits.default_timeout_ms),
            });
        }
        if !(1024..=10_485_760).contains(&limits.max_response_bytes) {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "limits.max_response_bytes",
                reason: format!(
                    "must be in 1024..=10485760, got {}",
                    limits.max_response_bytes
                ),
            });
        }

        let cb = &server.circuit_breaker;
        if !(1..=1000).contains(&cb.failure_threshold) {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "circuit_breaker.failure_threshold",
                reason: format!("must be in 1..=1000, got {}", cb.failure_threshold),
            });
        }
        if !(1000..=600_000).contains(&cb.window_ms) {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "circuit_breaker.window_ms",
                reason: format!("must be in 1000..=600000, got {}", cb.window_ms),
            });
        }
        if !(1000..=600_000).contains(&cb.cooldown_ms) {
            return Err(McpConfigError::InvalidField {
                server_id: server.server_id.clone(),
                field: "circuit_breaker.cooldown_ms",
                reason: format!("must be in 1000..=600000, got {}", cb.cooldown_ms),
            });
        }

        for (tool_name, policy) in &server.tool_policies {
            if !is_valid_id(tool_name) {
                return Err(McpConfigError::InvalidIdentifier {
                    field: "tool_policies",
                    value: tool_name.clone(),
                });
            }
            if let Some(timeout) = policy.timeout_ms
                && !(100..=300_000).contains(&timeout)
            {
                return Err(McpConfigError::InvalidField {
                    server_id: server.server_id.clone(),
                    field: "tool_policies.timeout_ms",
                    reason: format!(
                        "must be in 100..=300000 for tool {tool_name:?}, got {timeout}"
                    ),
                });
            }
        }
    }

    Ok(())
}
