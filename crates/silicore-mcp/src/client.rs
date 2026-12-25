use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use thiserror::Error;

use crate::config::PeripheralState;
use crate::jsonrpc::McpToolDefinition;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeripheralSnapshot {
    pub server_id: String,
    pub transport_type: &'static str,
    pub state: PeripheralState,
    pub failure_count: u64,
    pub last_probe_ms: u64,
    pub cached_tool_count: usize,
}

#[derive(Debug, Clone)]
pub enum PeripheralEvent {
    StateChanged(PeripheralSnapshot),
    ToolsDiscovered {
        snapshot: PeripheralSnapshot,
        tools: Vec<McpToolDefinition>,
    },
}

pub type PeripheralEventHook =
    Arc<dyn Fn(PeripheralEvent) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum McpTransportError {
    #[error("ERR_MCP_TRANSPORT_BROKEN: {0}")]
    TransportBroken(String),

    #[error("ERR_MCP_TIMEOUT")]
    Timeout,

    #[error("MCP handshake failed: {0}")]
    HandshakeFailed(String),

    #[error("MCP protocol error: {0}")]
    ProtocolError(String),

    #[error("MCP peripheral is shutting down")]
    Shutdown,
}

impl McpTransportError {
    pub fn transport_broken(reason: impl Into<String>) -> Self {
        Self::TransportBroken(reason.into())
    }

    pub const fn error_code(&self) -> &'static str {
        match self {
            Self::TransportBroken(_) | Self::HandshakeFailed(_) | Self::Shutdown => {
                "ERR_MCP_TRANSPORT_BROKEN"
            }
            Self::Timeout => "ERR_MCP_TIMEOUT",
            Self::ProtocolError(_) => "ERR_MCP_TOOL_ERROR",
        }
    }
}

/// Normalized output returned by `McpTransportClient::call_tool`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpCallOutput {
    pub content: Value,
    pub is_error: bool,
    pub latency_ms: u64,
}

/// Extracts `content` and `isError` from an MCP `tools/call` JSON-RPC result object.
pub fn extract_mcp_call_output(result: Value, latency_ms: u64) -> McpCallOutput {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let content = result.get("content").cloned().unwrap_or(result);
    McpCallOutput {
        content,
        is_error,
        latency_ms,
    }
}

/// Unified transport interface implemented by both `stdio` and `sse` MCP supervisors.
#[async_trait]
pub trait McpTransportClient: Send + Sync {
    fn server_id(&self) -> &str;
    fn transport_type(&self) -> &'static str;
    fn state(&self) -> PeripheralState;
    fn failure_count(&self) -> u64;
    fn last_probe_ms(&self) -> Option<u64>;
    fn cached_tools(&self) -> Vec<McpToolDefinition>;

    async fn call_tool(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, McpTransportError>;

    async fn call_tool_with_traceparent(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
        _traceparent: Option<&str>,
    ) -> Result<McpCallOutput, McpTransportError> {
        self.call_tool(tool, arguments, timeout).await
    }

    async fn shutdown(&self) -> Result<(), McpTransportError>;
}
