use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dashmap::DashMap;
use futures_util::StreamExt;
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde_json::{Value, json};
use tokio::sync::{Mutex, RwLock, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use url::Url;

use crate::client::{
    McpCallOutput, McpTransportClient, McpTransportError, PeripheralEvent, PeripheralEventHook,
    PeripheralSnapshot, extract_mcp_call_output,
};
use crate::config::{McpServerConfig, McpTransport, PeripheralState};
use crate::jsonrpc::{
    JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, McpToolDefinition, decode_response,
    encode_frame,
};
use crate::secrets::resolve_secret_ref;

const INITIAL_BACKOFF_MS: u64 = 250;
const MAX_BACKOFF_MS: u64 = 10_000;
const MAX_TOOLS_PAGES: usize = 100;
const DRAIN_GRACE_MS: u64 = 500;
const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Parsed Server-Sent Events frame (`RFC-003 §2.3 B`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseEvent {
    Comment(String),
    Message { event: String, data: String },
}

/// Incremental SSE parser safe across arbitrary UTF-8 chunk boundaries.
#[derive(Debug, Default)]
pub struct SseFrameParser {
    byte_buf: Vec<u8>,
    event_name: Option<String>,
    data_lines: Vec<String>,
}

impl SseFrameParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds raw bytes from an HTTP chunk stream and returns all completed SSE events.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.byte_buf.extend_from_slice(chunk);
        let mut out = Vec::new();

        // `\n` (0x0A) never appears inside multi-byte UTF-8 sequences, so line splitting
        // on raw bytes before decoding UTF-8 safely preserves split characters across chunks.
        while let Some(pos) = self.byte_buf.iter().position(|&b| b == b'\n') {
            let mut line_bytes: Vec<u8> = self.byte_buf.drain(..=pos).collect();
            line_bytes.pop(); // remove '\n'
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(ev) = self.process_line(&line) {
                out.push(ev);
            }
        }

        out
    }

    fn process_line(&mut self, line: &str) -> Option<SseEvent> {
        if line.is_empty() {
            if self.data_lines.is_empty() && self.event_name.is_none() {
                return None;
            }
            let event = self
                .event_name
                .take()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "message".to_owned());
            let data = self.data_lines.join("\n");
            self.data_lines.clear();
            return Some(SseEvent::Message { event, data });
        }

        if let Some(comment) = line.strip_prefix(':') {
            let text = comment.strip_prefix(' ').unwrap_or(comment);
            return Some(SseEvent::Comment(text.to_owned()));
        }

        let (field, raw_value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };

        match field {
            "event" => self.event_name = Some(raw_value.to_owned()),
            "data" => self.data_lines.push(raw_value.to_owned()),
            _ => {
                // Ignore `id:`, `retry:`, and unknown SSE fields.
            }
        }

        None
    }
}

/// Resolves an SSE `endpoint` event path (relative or absolute) against the stream URL.
pub fn resolve_endpoint_url(
    base_sse_url: &str,
    endpoint_data: &str,
) -> Result<Url, url::ParseError> {
    let base = Url::parse(base_sse_url)?;
    base.join(endpoint_data.trim())
}

fn build_http_client(headers_secret_ref: Option<&str>) -> Result<reqwest::Client, String> {
    let mut header_map = HeaderMap::new();
    if let Some(secret_ref) = headers_secret_ref {
        let secret = resolve_secret_ref(secret_ref)
            .map_err(|_| "failed to resolve SSE headers_secret_ref".to_owned())?;
        let parsed: BTreeMap<String, String> = serde_json::from_str(secret.expose())
            .map_err(|_| "SSE headers_secret_ref must resolve to a JSON string map".to_owned())?;
        for (name, value) in parsed {
            let header_name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| "invalid HTTP header name in SSE headers_secret_ref".to_owned())?;
            let mut header_value = HeaderValue::from_str(&value)
                .map_err(|_| "invalid HTTP header value in SSE headers_secret_ref".to_owned())?;
            header_value.set_sensitive(true);
            header_map.insert(header_name, header_value);
        }
    }

    reqwest::Client::builder()
        .default_headers(header_map)
        .build()
        .map_err(|e| format!("failed to build SSE HTTP client: {e}"))
}

#[derive(Clone)]
struct ActiveSseSession {
    client: reqwest::Client,
    post_url: Url,
}

type InFlightMap = Arc<DashMap<u64, oneshot::Sender<Result<JsonRpcResponse, McpTransportError>>>>;

struct SseShared {
    config: McpServerConfig,
    state_tx: watch::Sender<PeripheralState>,
    failure_count: AtomicU64,
    last_probe_ms: AtomicU64,
    cached_tools: StdRwLock<Vec<McpToolDefinition>>,
    next_id: AtomicU64,
    in_flight: InFlightMap,
    active_session: RwLock<Option<ActiveSseSession>>,
    hook: Option<PeripheralEventHook>,
}

impl SseShared {
    fn snapshot(&self) -> PeripheralSnapshot {
        let cached_tool_count = self.cached_tools.read().map(|t| t.len()).unwrap_or(0);
        PeripheralSnapshot {
            server_id: self.config.server_id.clone(),
            transport_type: "sse",
            state: *self.state_tx.borrow(),
            failure_count: self.failure_count.load(Ordering::Acquire),
            last_probe_ms: self.last_probe_ms.load(Ordering::Acquire),
            cached_tool_count,
        }
    }

    fn snapshot_with_state(
        &self,
        state: PeripheralState,
        cached_tool_count: usize,
    ) -> PeripheralSnapshot {
        PeripheralSnapshot {
            server_id: self.config.server_id.clone(),
            transport_type: "sse",
            state,
            failure_count: self.failure_count.load(Ordering::Acquire),
            last_probe_ms: self.last_probe_ms.load(Ordering::Acquire),
            cached_tool_count,
        }
    }

    async fn set_state(&self, state: PeripheralState) {
        self.last_probe_ms.store(now_ms(), Ordering::Release);
        let tool_count = self.cached_tools.read().map(|t| t.len()).unwrap_or(0);
        let snapshot = self.snapshot_with_state(state, tool_count);
        if let Some(hook) = &self.hook {
            hook(PeripheralEvent::StateChanged(snapshot)).await;
        }
        self.state_tx.send_replace(state);
    }

    async fn publish_ready_with_tools(&self, tools: Vec<McpToolDefinition>) {
        self.last_probe_ms.store(now_ms(), Ordering::Release);
        let tool_count = tools.len();
        if let Ok(mut guard) = self.cached_tools.write() {
            *guard = tools.clone();
        }
        let snapshot = self.snapshot_with_state(PeripheralState::Ready, tool_count);
        if let Some(hook) = &self.hook {
            hook(PeripheralEvent::ToolsDiscovered { snapshot, tools }).await;
        }
        self.state_tx.send_replace(PeripheralState::Ready);
    }

    fn drain_in_flight(&self, err: McpTransportError) {
        let keys: Vec<u64> = self.in_flight.iter().map(|entry| *entry.key()).collect();
        for key in keys {
            if let Some((_, tx)) = self.in_flight.remove(&key) {
                let _ = tx.send(Err(err.clone()));
            }
        }
    }

    fn next_request_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn send_jsonrpc_request(
        &self,
        session: &ActiveSseSession,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, McpTransportError> {
        self.send_jsonrpc_request_with_traceparent(session, method, params, timeout, None)
            .await
    }

    async fn send_jsonrpc_request_with_traceparent(
        &self,
        session: &ActiveSseSession,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> Result<Value, McpTransportError> {
        let deadline = Instant::now() + timeout;
        let id = self.next_request_id();
        let req = JsonRpcRequest::new(id, method, params);
        let body =
            encode_frame(&req).map_err(|e| McpTransportError::ProtocolError(e.to_string()))?;

        // Insert BEFORE sending POST so an ultra-fast SSE downlink response cannot race.
        let (resp_tx, resp_rx) = oneshot::channel();
        self.in_flight.insert(id, resp_tx);

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.in_flight.remove(&id);
            return Err(McpTransportError::Timeout);
        }

        let mut req_builder = session
            .client
            .post(session.post_url.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(tp) = traceparent {
            req_builder = req_builder.header("traceparent", tp);
        }

        let post_res = tokio::time::timeout(remaining, req_builder.send()).await;

        let response = match post_res {
            Err(_) => {
                self.in_flight.remove(&id);
                return Err(McpTransportError::Timeout);
            }
            Ok(Err(err)) => {
                self.in_flight.remove(&id);
                return Err(McpTransportError::transport_broken(format!(
                    "SSE POST failed: {}",
                    sanitize_reqwest_error(&err)
                )));
            }
            Ok(Ok(r)) => r,
        };

        let status = response.status();
        if !status.is_success() {
            self.in_flight.remove(&id);
            return Err(McpTransportError::transport_broken(format!(
                "SSE POST returned HTTP {status}"
            )));
        }

        let is_json = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|ct| ct.contains("application/json"))
            .unwrap_or(false);

        if is_json && status != reqwest::StatusCode::ACCEPTED {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let bytes_res = tokio::time::timeout(remaining, response.bytes()).await;
            let bytes = match bytes_res {
                Err(_) => {
                    self.in_flight.remove(&id);
                    return Err(McpTransportError::Timeout);
                }
                Ok(Err(err)) => {
                    self.in_flight.remove(&id);
                    return Err(McpTransportError::transport_broken(format!(
                        "failed to read inline SSE POST body: {}",
                        sanitize_reqwest_error(&err)
                    )));
                }
                Ok(Ok(b)) => b,
            };

            if !bytes.is_empty() {
                self.in_flight.remove(&id);
                let resp = decode_response(&String::from_utf8_lossy(&bytes)).map_err(|e| {
                    McpTransportError::ProtocolError(format!("invalid inline JSON-RPC body: {e}"))
                })?;
                return unwrap_jsonrpc_response(resp);
            }
        }

        // Standard MCP SSE async mode (`202 Accepted` or empty body): await SSE `message` frame.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.in_flight.remove(&id);
            return Err(McpTransportError::Timeout);
        }

        match tokio::time::timeout(remaining, resp_rx).await {
            Err(_) => {
                self.in_flight.remove(&id);
                Err(McpTransportError::Timeout)
            }
            Ok(Err(_)) => Err(McpTransportError::transport_broken(
                "ERR_MCP_TRANSPORT_BROKEN",
            )),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Ok(Ok(resp))) => unwrap_jsonrpc_response(resp),
        }
    }

    async fn send_notification(
        &self,
        session: &ActiveSseSession,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<(), McpTransportError> {
        let notif = JsonRpcNotification::new(method, params);
        let body =
            encode_frame(&notif).map_err(|e| McpTransportError::ProtocolError(e.to_string()))?;

        let post_res = tokio::time::timeout(
            timeout,
            session
                .client
                .post(session.post_url.clone())
                .header(CONTENT_TYPE, "application/json")
                .body(body)
                .send(),
        )
        .await;

        match post_res {
            Err(_) => Err(McpTransportError::Timeout),
            Ok(Err(err)) => Err(McpTransportError::transport_broken(format!(
                "SSE notification POST failed: {}",
                sanitize_reqwest_error(&err)
            ))),
            Ok(Ok(r)) if r.status().is_success() => Ok(()),
            Ok(Ok(r)) => Err(McpTransportError::transport_broken(format!(
                "SSE notification returned HTTP {}",
                r.status()
            ))),
        }
    }
}

fn unwrap_jsonrpc_response(resp: JsonRpcResponse) -> Result<Value, McpTransportError> {
    if let Some(err) = resp.error {
        Err(McpTransportError::ProtocolError(format!(
            "JSON-RPC error ({}): {}",
            err.code, err.message
        )))
    } else {
        Ok(resp.result.unwrap_or(Value::Null))
    }
}

/// Strips URL/header specifics so reqwest errors cannot accidentally leak sensitive tokens.
fn sanitize_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "request timed out".to_owned()
    } else if err.is_connect() {
        "connection failed".to_owned()
    } else if err.is_body() {
        "body stream error".to_owned()
    } else if let Some(status) = err.status() {
        format!("HTTP {status}")
    } else {
        "HTTP transport error".to_owned()
    }
}

/// Supervises a remote HTTP `SSE` MCP peripheral (`RFC-003 §2.3 B`).
#[derive(Clone)]
pub struct SsePeripheralSupervisor {
    shared: Arc<SseShared>,
    shutdown_tx: watch::Sender<bool>,
    supervisor_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl SsePeripheralSupervisor {
    pub fn spawn(
        config: McpServerConfig,
        hook: Option<PeripheralEventHook>,
    ) -> Result<Self, McpTransportError> {
        if !matches!(config.transport, McpTransport::Sse { .. }) {
            return Err(McpTransportError::HandshakeFailed(format!(
                "invalid transport for SSE supervisor: {}",
                config.server_id
            )));
        }

        let (state_tx, _state_rx) = watch::channel(PeripheralState::Disconnected);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(SseShared {
            config,
            state_tx,
            failure_count: AtomicU64::new(0),
            last_probe_ms: AtomicU64::new(0),
            cached_tools: StdRwLock::new(Vec::new()),
            next_id: AtomicU64::new(1),
            in_flight: Arc::new(DashMap::new()),
            active_session: RwLock::new(None),
            hook,
        });

        let handle = tokio::spawn(run_supervision_loop(Arc::clone(&shared), shutdown_rx));

        Ok(Self {
            shared,
            shutdown_tx,
            supervisor_handle: Arc::new(Mutex::new(Some(handle))),
        })
    }

    pub fn snapshot(&self) -> PeripheralSnapshot {
        self.shared.snapshot()
    }

    pub async fn wait_for_state(&self, target: PeripheralState, timeout: Duration) -> bool {
        let mut rx = self.shared.state_tx.subscribe();
        if *rx.borrow_and_update() == target {
            return true;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    if *rx.borrow() == target {
                        return true;
                    }
                }
                _ => return false,
            }
        }
    }
}

#[async_trait]
impl McpTransportClient for SsePeripheralSupervisor {
    fn server_id(&self) -> &str {
        &self.shared.config.server_id
    }

    fn transport_type(&self) -> &'static str {
        "sse"
    }

    fn state(&self) -> PeripheralState {
        *self.shared.state_tx.borrow()
    }

    fn failure_count(&self) -> u64 {
        self.shared.failure_count.load(Ordering::Acquire)
    }

    fn last_probe_ms(&self) -> Option<u64> {
        match self.shared.last_probe_ms.load(Ordering::Acquire) {
            0 => None,
            ts => Some(ts),
        }
    }

    fn cached_tools(&self) -> Vec<McpToolDefinition> {
        self.shared
            .cached_tools
            .read()
            .map(|t| t.clone())
            .unwrap_or_default()
    }

    async fn call_tool(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, McpTransportError> {
        self.call_tool_with_traceparent(tool, arguments, timeout, None)
            .await
    }

    async fn call_tool_with_traceparent(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> Result<McpCallOutput, McpTransportError> {
        if self.state() != PeripheralState::Ready {
            return Err(McpTransportError::transport_broken(
                "ERR_MCP_TRANSPORT_BROKEN",
            ));
        }

        let session = {
            let guard = self.shared.active_session.read().await;
            guard
                .clone()
                .ok_or_else(|| McpTransportError::transport_broken("ERR_MCP_TRANSPORT_BROKEN"))?
        };

        let start = Instant::now();
        let mut params = json!({
            "name": tool,
            "arguments": arguments,
        });
        if let Some(tp) = traceparent {
            params["_meta"] = json!({ "traceparent": tp });
        }
        let result = self
            .shared
            .send_jsonrpc_request_with_traceparent(
                &session,
                "tools/call",
                Some(params),
                timeout,
                traceparent,
            )
            .await?;
        let latency_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(extract_mcp_call_output(result, latency_ms))
    }

    async fn shutdown(&self) -> Result<(), McpTransportError> {
        let _ = self.shutdown_tx.send(true);
        let handle = self.supervisor_handle.lock().await.take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        Ok(())
    }
}

async fn run_handshake(
    shared: &SseShared,
    session: &ActiveSseSession,
    timeout: Duration,
) -> Result<Vec<McpToolDefinition>, McpTransportError> {
    let deadline = Instant::now() + timeout;

    let init_params = json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {
            "name": "silicore-kernel",
            "version": env!("CARGO_PKG_VERSION"),
        }
    });

    let init_res = shared
        .send_jsonrpc_request(
            session,
            "initialize",
            Some(init_params),
            deadline.saturating_duration_since(Instant::now()),
        )
        .await?;
    if !init_res.is_object() {
        return Err(McpTransportError::HandshakeFailed(
            "initialize result must be a JSON object".to_owned(),
        ));
    }

    shared
        .send_notification(
            session,
            "notifications/initialized",
            None,
            deadline.saturating_duration_since(Instant::now()),
        )
        .await?;

    let mut all_tools = Vec::new();
    let mut cursor: Option<String> = None;
    for _page in 0..MAX_TOOLS_PAGES {
        let params = cursor.as_deref().map(|c| json!({ "cursor": c }));
        let result = shared
            .send_jsonrpc_request(
                session,
                "tools/list",
                params,
                deadline.saturating_duration_since(Instant::now()),
            )
            .await?;

        let raw_tools = result
            .get("tools")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let page_tools: Vec<McpToolDefinition> =
            serde_json::from_value(raw_tools).map_err(|e| {
                McpTransportError::HandshakeFailed(format!("invalid tools/list payload: {e}"))
            })?;
        all_tools.extend(page_tools);

        match result.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() => cursor = Some(next.to_owned()),
            _ => return Ok(all_tools),
        }
    }

    Err(McpTransportError::HandshakeFailed(format!(
        "tools/list exceeded {MAX_TOOLS_PAGES} pages"
    )))
}

async fn graceful_drain(shared: &SseShared, reader_handle: JoinHandle<()>) {
    shared.set_state(PeripheralState::Draining).await;
    *shared.active_session.write().await = None;

    let deadline = tokio::time::Instant::now() + Duration::from_millis(DRAIN_GRACE_MS);
    while !shared.in_flight.is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    reader_handle.abort();
    shared.drain_in_flight(McpTransportError::Shutdown);
    shared.set_state(PeripheralState::Stopped).await;
}

async fn run_supervision_loop(shared: Arc<SseShared>, mut shutdown_rx: watch::Receiver<bool>) {
    let server_id = shared.config.server_id.clone();
    let McpTransport::Sse {
        endpoint_url,
        headers_secret_ref,
        connect_timeout_ms,
        heartbeat_timeout_ms,
    } = shared.config.transport.clone()
    else {
        return;
    };

    let mut backoff_ms = INITIAL_BACKOFF_MS;
    let connect_timeout = Duration::from_millis(connect_timeout_ms);
    let heartbeat_timeout = Duration::from_millis(heartbeat_timeout_ms);

    loop {
        if *shutdown_rx.borrow() {
            shared.set_state(PeripheralState::Stopped).await;
            break;
        }

        shared.set_state(PeripheralState::Initializing).await;

        let client = match build_http_client(headers_secret_ref.as_deref()) {
            Ok(c) => c,
            Err(err) => {
                warn!(server_id = %server_id, error = %err, "failed to configure SSE HTTP client");
                shared.failure_count.fetch_add(1, Ordering::AcqRel);
                shared.set_state(PeripheralState::Backoff).await;
                if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                    shared.set_state(PeripheralState::Stopped).await;
                    break;
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                continue;
            }
        };

        let connect_deadline = Instant::now() + connect_timeout;
        let get_fut = client
            .get(&endpoint_url)
            .header(ACCEPT, "text/event-stream")
            .send();

        let response = tokio::select! {
            res = tokio::time::timeout(connect_timeout, get_fut) => {
                match res {
                    Ok(Ok(r)) if r.status().is_success() => r,
                    Ok(Ok(r)) => {
                        warn!(server_id = %server_id, status = %r.status(), "SSE handshake HTTP error");
                        shared.failure_count.fetch_add(1, Ordering::AcqRel);
                        shared.set_state(PeripheralState::Backoff).await;
                        if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                            shared.set_state(PeripheralState::Stopped).await;
                            break;
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                        continue;
                    }
                    Ok(Err(err)) => {
                        warn!(server_id = %server_id, error = %sanitize_reqwest_error(&err), "SSE connect failed");
                        shared.failure_count.fetch_add(1, Ordering::AcqRel);
                        shared.set_state(PeripheralState::Backoff).await;
                        if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                            shared.set_state(PeripheralState::Stopped).await;
                            break;
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                        continue;
                    }
                    Err(_) => {
                        warn!(server_id = %server_id, "SSE connect timed out");
                        shared.failure_count.fetch_add(1, Ordering::AcqRel);
                        shared.set_state(PeripheralState::Backoff).await;
                        if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                            shared.set_state(PeripheralState::Stopped).await;
                            break;
                        }
                        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                        continue;
                    }
                }
            }
            _ = shutdown_rx.changed() => {
                shared.set_state(PeripheralState::Stopped).await;
                break;
            }
        };

        let mut stream = response.bytes_stream();
        let mut parser = SseFrameParser::new();
        let mut buffered_events = Vec::new();
        let mut post_url: Option<Url> = None;

        while post_url.is_none() {
            let remaining = connect_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let chunk_opt = tokio::select! {
                res = tokio::time::timeout(remaining, stream.next()) => res,
                _ = shutdown_rx.changed() => {
                    shared.set_state(PeripheralState::Stopped).await;
                    return;
                }
            };
            match chunk_opt {
                Ok(Some(Ok(bytes))) => {
                    for ev in parser.push_bytes(&bytes) {
                        if let SseEvent::Message { event, data } = &ev
                            && event == "endpoint"
                        {
                            match resolve_endpoint_url(&endpoint_url, data) {
                                Ok(url) => post_url = Some(url),
                                Err(err) => {
                                    warn!(server_id = %server_id, error = %err, "invalid SSE endpoint URL");
                                }
                            }
                        } else {
                            buffered_events.push(ev);
                        }
                    }
                }
                _ => break,
            }
        }

        let Some(post_url) = post_url else {
            warn!(server_id = %server_id, "SSE stream did not provide valid endpoint event in time");
            shared.failure_count.fetch_add(1, Ordering::AcqRel);
            shared.set_state(PeripheralState::Backoff).await;
            if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                shared.set_state(PeripheralState::Stopped).await;
                break;
            }
            backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
            continue;
        };

        let session = ActiveSseSession { client, post_url };
        let reader_in_flight = Arc::clone(&shared.in_flight);
        let reader_server_id = server_id.clone();

        let mut reader_handle = tokio::spawn(async move {
            let mut last_activity = Instant::now();

            // Process any message events received alongside the endpoint event.
            for ev in buffered_events {
                if handle_sse_event(&reader_server_id, &reader_in_flight, ev) {
                    last_activity = Instant::now();
                }
            }

            loop {
                let elapsed = last_activity.elapsed();
                let remaining = heartbeat_timeout.saturating_sub(elapsed);
                if remaining.is_zero() {
                    warn!(server_id = %reader_server_id, "SSE heartbeat timeout exceeded");
                    break;
                }

                match tokio::time::timeout(remaining, stream.next()).await {
                    Err(_) => {
                        warn!(server_id = %reader_server_id, "SSE heartbeat timeout exceeded");
                        break;
                    }
                    Ok(None) => {
                        warn!(server_id = %reader_server_id, "SSE stream closed by server");
                        break;
                    }
                    Ok(Some(Err(err))) => {
                        warn!(server_id = %reader_server_id, error = %sanitize_reqwest_error(&err), "SSE stream read error");
                        break;
                    }
                    Ok(Some(Ok(bytes))) => {
                        for ev in parser.push_bytes(&bytes) {
                            if handle_sse_event(&reader_server_id, &reader_in_flight, ev) {
                                last_activity = Instant::now();
                            }
                        }
                    }
                }
            }
        });

        let handshake_timeout = Duration::from_millis(shared.config.limits.default_timeout_ms);
        let handshake_res = tokio::select! {
            res = run_handshake(&shared, &session, handshake_timeout) => Some(res),
            _ = shutdown_rx.changed() => None,
        };

        let tools = match handshake_res {
            None => {
                graceful_drain(&shared, reader_handle).await;
                break;
            }
            Some(Ok(tools)) => tools,
            Some(Err(err)) => {
                warn!(server_id = %server_id, error = %err, "SSE MCP handshake failed");
                reader_handle.abort();
                shared.drain_in_flight(McpTransportError::transport_broken(
                    "ERR_MCP_TRANSPORT_BROKEN",
                ));
                shared.failure_count.fetch_add(1, Ordering::AcqRel);
                shared.set_state(PeripheralState::Backoff).await;
                if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                    shared.set_state(PeripheralState::Stopped).await;
                    break;
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                continue;
            }
        };

        backoff_ms = INITIAL_BACKOFF_MS;
        *shared.active_session.write().await = Some(session);
        shared.publish_ready_with_tools(tools).await;
        info!(server_id = %server_id, "SSE MCP peripheral READY");

        let shutdown_requested = tokio::select! {
            changed = shutdown_rx.changed() => changed.is_ok() && *shutdown_rx.borrow(),
            _ = &mut reader_handle => false,
        };

        if shutdown_requested {
            graceful_drain(&shared, reader_handle).await;
            break;
        }

        *shared.active_session.write().await = None;
        reader_handle.abort();
        shared.drain_in_flight(McpTransportError::transport_broken(
            "ERR_MCP_TRANSPORT_BROKEN",
        ));
        shared.failure_count.fetch_add(1, Ordering::AcqRel);
        shared.set_state(PeripheralState::Backoff).await;

        if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
            shared.set_state(PeripheralState::Stopped).await;
            break;
        }
        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
    }
}

fn handle_sse_event(server_id: &str, in_flight: &InFlightMap, event: SseEvent) -> bool {
    match event {
        SseEvent::Comment(_) => true,
        SseEvent::Message { event, data } => {
            if event == "message" {
                match decode_response(&data) {
                    Ok(resp) => {
                        if let Some(id) = resp.id {
                            if let Some((_, tx)) = in_flight.remove(&id) {
                                let _ = tx.send(Ok(resp));
                            } else {
                                debug!(server_id = %server_id, id, "unmatched SSE JSON-RPC response id");
                            }
                        } else {
                            debug!(server_id = %server_id, "ignored server-initiated SSE MCP notification");
                        }
                    }
                    Err(err) => {
                        warn!(server_id = %server_id, error = %err, "failed to parse SSE JSON-RPC message");
                    }
                }
            }
            true
        }
    }
}

async fn sleep_or_shutdown(shutdown_rx: &mut watch::Receiver<bool>, backoff_ms: u64) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => false,
        changed = shutdown_rx.changed() => changed.is_ok() && *shutdown_rx.borrow(),
    }
}
