use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub const JSONRPC_VERSION: &str = "2.0";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: u64,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcRequest {
    pub fn new(id: u64, method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            method: method.into(),
            params,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcNotification {
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            method: method.into(),
            params,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpToolDefinition {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

#[derive(Debug, Error)]
pub enum JsonRpcFrameError {
    #[error("failed to serialize JSON-RPC frame: {0}")]
    Serialize(#[from] serde_json::Error),

    #[error("JSON-RPC frame contains embedded newline")]
    EmbeddedNewline,
}

/// Serializes a JSON-RPC message as a single newline-delimited frame.
///
/// Rejects frames containing embedded `\n` or `\r` characters.
pub fn encode_frame<T: Serialize>(msg: &T) -> Result<String, JsonRpcFrameError> {
    let encoded = serde_json::to_string(msg)?;
    if encoded.contains('\n') || encoded.contains('\r') {
        return Err(JsonRpcFrameError::EmbeddedNewline);
    }
    Ok(encoded)
}

/// Parses a single newline-delimited JSON-RPC response line.
pub fn decode_response(line: &str) -> Result<JsonRpcResponse, serde_json::Error> {
    serde_json::from_str(line)
}

fn is_valid_lower_hex_nonzero(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && s.bytes().any(|b| b != b'0')
}

/// Formats a W3C Trace Context `traceparent` header value (`00-{trace_id}-{span_id}-01`)
/// only when `trace_id` is 32 non-zero lowercase hex chars and `span_id` is 16 non-zero
/// lowercase hex chars.
pub fn format_traceparent(trace_id: &str, span_id: &str) -> Option<String> {
    if is_valid_lower_hex_nonzero(trace_id, 32) && is_valid_lower_hex_nonzero(span_id, 16) {
        Some(format!("00-{trace_id}-{span_id}-01"))
    } else {
        None
    }
}
