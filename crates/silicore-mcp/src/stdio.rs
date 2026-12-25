use std::process::Stdio;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dashmap::DashMap;
use serde_json::{Value, json};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::client::{
    McpCallOutput, McpTransportClient, McpTransportError, extract_mcp_call_output,
};
pub use crate::client::{PeripheralEvent, PeripheralEventHook, PeripheralSnapshot};
use crate::config::{McpServerConfig, McpTransport, PeripheralState};
use crate::jsonrpc::{
    JsonRpcFrameError, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, McpToolDefinition,
    decode_response, encode_frame,
};
use crate::secrets::{SecretError, resolve_secret_ref};

const INITIAL_BACKOFF_MS: u64 = 250;
const MAX_BACKOFF_MS: u64 = 10_000;
const MAX_TOOLS_PAGES: usize = 100;
const WRITER_CHANNEL_CAPACITY: usize = 256;
const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[derive(Debug, Error)]
pub enum StdioError {
    #[error("invalid transport for stdio supervisor: {0}")]
    InvalidTransport(String),

    #[error("failed to resolve secret for env var {var:?}: {source}")]
    SecretResolution {
        var: String,
        #[source]
        source: SecretError,
    },

    #[error("failed to spawn stdio peripheral: {0}")]
    SpawnFailed(#[source] std::io::Error),

    #[error(transparent)]
    Frame(#[from] JsonRpcFrameError),

    #[error("{0}")]
    TransportBroken(&'static str),

    #[error("timeout waiting for {method} after {timeout_ms}ms")]
    Timeout { method: String, timeout_ms: u64 },

    #[error("JSON-RPC error ({code}): {message}")]
    RpcError {
        code: i64,
        message: String,
        data: Option<Value>,
    },

    #[error("MCP handshake failed: {0}")]
    HandshakeFailed(String),
}

impl StdioError {
    pub fn transport_broken() -> Self {
        Self::TransportBroken("ERR_MCP_TRANSPORT_BROKEN")
    }
}

type InFlightMap = Arc<DashMap<u64, oneshot::Sender<Result<JsonRpcResponse, StdioError>>>>;

struct SupervisorShared {
    config: McpServerConfig,
    state_tx: watch::Sender<PeripheralState>,
    failure_count: AtomicU64,
    last_probe_ms: AtomicU64,
    child_pid: AtomicU32,
    cached_tools: StdRwLock<Vec<McpToolDefinition>>,
    next_id: AtomicU64,
    in_flight: InFlightMap,
    active_writer: RwLock<Option<mpsc::Sender<String>>>,
    hook: Option<PeripheralEventHook>,
}

impl SupervisorShared {
    fn snapshot(&self) -> PeripheralSnapshot {
        let cached_tool_count = self.cached_tools.read().map(|t| t.len()).unwrap_or(0);
        PeripheralSnapshot {
            server_id: self.config.server_id.clone(),
            transport_type: "stdio",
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
            transport_type: "stdio",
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
        // Publish tools & state to hook (e.g., Redis) BEFORE exposing Ready to callers.
        if let Some(hook) = &self.hook {
            hook(PeripheralEvent::ToolsDiscovered { snapshot, tools }).await;
        }
        self.state_tx.send_replace(PeripheralState::Ready);
    }

    fn drain_in_flight(&self) {
        let keys: Vec<u64> = self.in_flight.iter().map(|entry| *entry.key()).collect();
        for key in keys {
            if let Some((_, tx)) = self.in_flight.remove(&key) {
                let _ = tx.send(Err(StdioError::transport_broken()));
            }
        }
    }

    fn next_request_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn send_request(
        &self,
        writer_tx: &mpsc::Sender<String>,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, StdioError> {
        let id = self.next_request_id();
        let req = JsonRpcRequest::new(id, method, params);
        let frame = encode_frame(&req)?;

        let (resp_tx, resp_rx) = oneshot::channel();
        self.in_flight.insert(id, resp_tx);

        if writer_tx.send(frame).await.is_err() {
            self.in_flight.remove(&id);
            return Err(StdioError::transport_broken());
        }

        let waited = tokio::time::timeout(timeout, resp_rx).await;
        match waited {
            Err(_) => {
                self.in_flight.remove(&id);
                Err(StdioError::Timeout {
                    method: method.to_owned(),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                })
            }
            Ok(Err(_)) => Err(StdioError::transport_broken()),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Ok(Ok(resp))) => {
                if let Some(err) = resp.error {
                    Err(StdioError::RpcError {
                        code: err.code,
                        message: err.message,
                        data: err.data,
                    })
                } else {
                    Ok(resp.result.unwrap_or(Value::Null))
                }
            }
        }
    }
}

/// Supervises a single local `stdio` MCP peripheral subprocess (`RFC-003 §2.3 A`).
#[derive(Clone)]
pub struct StdioPeripheralSupervisor {
    shared: Arc<SupervisorShared>,
    shutdown_tx: watch::Sender<bool>,
    supervisor_handle: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl StdioPeripheralSupervisor {
    pub fn spawn(
        config: McpServerConfig,
        hook: Option<PeripheralEventHook>,
    ) -> Result<Self, StdioError> {
        if !matches!(config.transport, McpTransport::Stdio { .. }) {
            return Err(StdioError::InvalidTransport(config.server_id));
        }

        let (state_tx, _state_rx) = watch::channel(PeripheralState::Disconnected);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(SupervisorShared {
            config,
            state_tx,
            failure_count: AtomicU64::new(0),
            last_probe_ms: AtomicU64::new(0),
            child_pid: AtomicU32::new(0),
            cached_tools: StdRwLock::new(Vec::new()),
            next_id: AtomicU64::new(1),
            in_flight: Arc::new(DashMap::new()),
            active_writer: RwLock::new(None),
            hook,
        });

        let handle = tokio::spawn(run_supervision_loop(Arc::clone(&shared), shutdown_rx));

        Ok(Self {
            shared,
            shutdown_tx,
            supervisor_handle: Arc::new(Mutex::new(Some(handle))),
        })
    }

    pub fn server_id(&self) -> &str {
        &self.shared.config.server_id
    }

    pub fn config(&self) -> &McpServerConfig {
        &self.shared.config
    }

    pub fn state(&self) -> PeripheralState {
        *self.shared.state_tx.borrow()
    }

    pub fn failure_count(&self) -> u64 {
        self.shared.failure_count.load(Ordering::Acquire)
    }

    pub fn last_probe_ms(&self) -> u64 {
        self.shared.last_probe_ms.load(Ordering::Acquire)
    }

    pub fn child_pid(&self) -> Option<u32> {
        match self.shared.child_pid.load(Ordering::Acquire) {
            0 => None,
            pid => Some(pid),
        }
    }

    pub fn cached_tools(&self) -> Vec<McpToolDefinition> {
        self.shared
            .cached_tools
            .read()
            .map(|t| t.clone())
            .unwrap_or_default()
    }

    pub fn snapshot(&self) -> PeripheralSnapshot {
        self.shared.snapshot()
    }

    /// Waits until the peripheral transitions to `target` or `timeout` elapses.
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

    /// Dispatches a JSON-RPC `tools/call` invocation over the active multiplexed pipe.
    pub async fn call_tool(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<Value, StdioError> {
        self.call_tool_with_traceparent(tool, arguments, timeout, None)
            .await
    }

    /// Dispatches a JSON-RPC `tools/call` invocation carrying an optional W3C `traceparent`
    /// inside `params._meta.traceparent`.
    pub async fn call_tool_with_traceparent(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> Result<Value, StdioError> {
        if self.state() != PeripheralState::Ready {
            return Err(StdioError::transport_broken());
        }

        let writer_tx = {
            let guard = self.shared.active_writer.read().await;
            guard.clone().ok_or_else(StdioError::transport_broken)?
        };

        let mut params = json!({
            "name": tool,
            "arguments": arguments,
        });
        if let Some(tp) = traceparent {
            params["_meta"] = json!({ "traceparent": tp });
        }

        let id = self.shared.next_request_id();
        let req = JsonRpcRequest::new(id, "tools/call", Some(params));
        let frame = encode_frame(&req)?;

        let (resp_tx, resp_rx) = oneshot::channel();
        self.shared.in_flight.insert(id, resp_tx);

        if writer_tx.send(frame).await.is_err() {
            self.shared.in_flight.remove(&id);
            return Err(StdioError::transport_broken());
        }

        match tokio::time::timeout(timeout, resp_rx).await {
            Err(_) => {
                self.shared.in_flight.remove(&id);
                Err(StdioError::Timeout {
                    method: format!("tools/call:{tool}"),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                })
            }
            Ok(Err(_)) => Err(StdioError::transport_broken()),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Ok(Ok(resp))) => {
                if let Some(err) = resp.error {
                    Err(StdioError::RpcError {
                        code: err.code,
                        message: err.message,
                        data: err.data,
                    })
                } else {
                    Ok(resp.result.unwrap_or(Value::Null))
                }
            }
        }
    }

    /// Gracefully drains and terminates the supervised child process group.
    pub async fn shutdown(&self) -> Result<(), StdioError> {
        let _ = self.shutdown_tx.send(true);
        let handle = self.supervisor_handle.lock().await.take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        Ok(())
    }
}

#[async_trait]
impl McpTransportClient for StdioPeripheralSupervisor {
    fn server_id(&self) -> &str {
        self.server_id()
    }

    fn transport_type(&self) -> &'static str {
        "stdio"
    }

    fn state(&self) -> PeripheralState {
        self.state()
    }

    fn failure_count(&self) -> u64 {
        self.failure_count()
    }

    fn last_probe_ms(&self) -> Option<u64> {
        match self.last_probe_ms() {
            0 => None,
            ts => Some(ts),
        }
    }

    fn cached_tools(&self) -> Vec<McpToolDefinition> {
        self.cached_tools()
    }

    async fn call_tool(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, McpTransportError> {
        McpTransportClient::call_tool_with_traceparent(self, tool, arguments, timeout, None).await
    }

    async fn call_tool_with_traceparent(
        &self,
        tool: &str,
        arguments: Value,
        timeout: Duration,
        traceparent: Option<&str>,
    ) -> Result<McpCallOutput, McpTransportError> {
        let start = Instant::now();
        match self
            .call_tool_with_traceparent(tool, arguments, timeout, traceparent)
            .await
        {
            Ok(result) => {
                let latency_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
                Ok(extract_mcp_call_output(result, latency_ms))
            }
            Err(StdioError::TransportBroken(code)) => {
                Err(McpTransportError::TransportBroken(code.to_owned()))
            }
            Err(StdioError::Timeout { .. }) => Err(McpTransportError::Timeout),
            Err(StdioError::RpcError { code, message, .. }) => Err(
                McpTransportError::ProtocolError(format!("JSON-RPC error ({code}): {message}")),
            ),
            Err(StdioError::HandshakeFailed(msg)) => Err(McpTransportError::HandshakeFailed(msg)),
            Err(other) => Err(McpTransportError::TransportBroken(other.to_string())),
        }
    }

    async fn shutdown(&self) -> Result<(), McpTransportError> {
        self.shutdown()
            .await
            .map_err(|e| McpTransportError::TransportBroken(e.to_string()))
    }
}

fn build_scrubbed_command(config: &McpServerConfig) -> Result<(Command, u64), StdioError> {
    let McpTransport::Stdio {
        command,
        args,
        env_allowlist,
        env_secret_refs,
        working_dir,
        shutdown_grace_ms,
    } = &config.transport
    else {
        return Err(StdioError::InvalidTransport(config.server_id.clone()));
    };

    let mut cmd = Command::new(command);
    cmd.args(args);
    cmd.env_clear();

    for var in env_allowlist {
        if let Ok(value) = std::env::var(var) {
            cmd.env(var, value);
        }
    }

    for (var, secret_ref) in env_secret_refs {
        let secret =
            resolve_secret_ref(secret_ref).map_err(|source| StdioError::SecretResolution {
                var: var.clone(),
                source,
            })?;
        cmd.env(var, secret.expose());
    }

    if let Some(dir) = working_dir {
        cmd.current_dir(dir);
    }

    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    #[cfg(unix)]
    cmd.process_group(0);

    Ok((cmd, *shutdown_grace_ms))
}

async fn run_handshake(
    shared: &SupervisorShared,
    writer_tx: &mpsc::Sender<String>,
    timeout: Duration,
) -> Result<Vec<McpToolDefinition>, StdioError> {
    let init_params = json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {
            "name": "silicore-kernel",
            "version": env!("CARGO_PKG_VERSION"),
        }
    });

    let init_result = shared
        .send_request(writer_tx, "initialize", Some(init_params), timeout)
        .await?;
    if !init_result.is_object() {
        return Err(StdioError::HandshakeFailed(
            "initialize result must be a JSON object".to_owned(),
        ));
    }

    let initialized = JsonRpcNotification::new("notifications/initialized", None);
    let frame = encode_frame(&initialized)?;
    writer_tx
        .send(frame)
        .await
        .map_err(|_| StdioError::transport_broken())?;

    let mut all_tools = Vec::new();
    let mut cursor: Option<String> = None;
    for _page in 0..MAX_TOOLS_PAGES {
        let params = cursor.as_deref().map(|c| json!({ "cursor": c }));
        let result = shared
            .send_request(writer_tx, "tools/list", params, timeout)
            .await?;

        let raw_tools = result
            .get("tools")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let page_tools: Vec<McpToolDefinition> = serde_json::from_value(raw_tools)
            .map_err(|e| StdioError::HandshakeFailed(format!("invalid tools/list payload: {e}")))?;
        all_tools.extend(page_tools);

        match result.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() => cursor = Some(next.to_owned()),
            _ => return Ok(all_tools),
        }
    }

    Err(StdioError::HandshakeFailed(format!(
        "tools/list exceeded {MAX_TOOLS_PAGES} pages"
    )))
}

#[cfg(unix)]
fn signal_process_group(pid: u32, sig: libc::c_int) {
    if pid > 0
        && let Ok(pgid) = libc::pid_t::try_from(pid)
    {
        // Child was spawned with process_group(0), so -pid targets its isolated group.
        unsafe {
            let _ = libc::kill(-pgid, sig);
        }
    }
}

async fn graceful_teardown(
    shared: &SupervisorShared,
    child: &mut Child,
    pid: u32,
    shutdown_grace_ms: u64,
    writer_handle: JoinHandle<()>,
    reader_handle: JoinHandle<()>,
    stderr_handle: JoinHandle<()>,
) {
    shared.set_state(PeripheralState::Draining).await;
    *shared.active_writer.write().await = None;
    shared.drain_in_flight();

    let first_wait_ms = shutdown_grace_ms.min(500);
    let exited = tokio::time::timeout(Duration::from_millis(first_wait_ms), child.wait()).await;

    if exited.is_err() {
        #[cfg(unix)]
        signal_process_group(pid, libc::SIGTERM);

        let remaining_ms = shutdown_grace_ms.saturating_sub(first_wait_ms);
        let exited_after_term =
            tokio::time::timeout(Duration::from_millis(remaining_ms), child.wait()).await;

        if exited_after_term.is_err() {
            #[cfg(unix)]
            signal_process_group(pid, libc::SIGKILL);
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }

    shared.child_pid.store(0, Ordering::Release);
    writer_handle.abort();
    reader_handle.abort();
    stderr_handle.abort();
    shared.set_state(PeripheralState::Stopped).await;
}

async fn abort_child(
    shared: &SupervisorShared,
    child: &mut Child,
    pid: u32,
    writer_handle: JoinHandle<()>,
    reader_handle: JoinHandle<()>,
    stderr_handle: JoinHandle<()>,
) {
    *shared.active_writer.write().await = None;
    #[cfg(unix)]
    signal_process_group(pid, libc::SIGKILL);
    let _ = child.kill().await;
    let _ = child.wait().await;
    shared.child_pid.store(0, Ordering::Release);
    writer_handle.abort();
    reader_handle.abort();
    stderr_handle.abort();
    shared.drain_in_flight();
}

async fn run_supervision_loop(
    shared: Arc<SupervisorShared>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let server_id = shared.config.server_id.clone();
    let mut backoff_ms = INITIAL_BACKOFF_MS;

    loop {
        if *shutdown_rx.borrow() {
            shared.set_state(PeripheralState::Stopped).await;
            break;
        }

        shared.set_state(PeripheralState::Initializing).await;

        let (mut cmd, shutdown_grace_ms) = match build_scrubbed_command(&shared.config) {
            Ok(pair) => pair,
            Err(err) => {
                warn!(server_id = %server_id, error = %err, "failed to prepare stdio command");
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

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                warn!(server_id = %server_id, error = %err, "failed to spawn stdio peripheral");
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

        let pid = child.id().unwrap_or(0);
        shared.child_pid.store(pid, Ordering::Release);
        info!(server_id = %server_id, pid, "spawned stdio MCP peripheral");

        let (Some(mut stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            warn!(server_id = %server_id, "missing stdio pipes on spawned child");
            let _ = child.kill().await;
            let _ = child.wait().await;
            shared.child_pid.store(0, Ordering::Release);
            shared.failure_count.fetch_add(1, Ordering::AcqRel);
            shared.set_state(PeripheralState::Backoff).await;
            if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
                shared.set_state(PeripheralState::Stopped).await;
                break;
            }
            backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
            continue;
        };

        // Dedicated stderr reader: strictly structured logging, never parsed as JSON-RPC.
        let stderr_server_id = server_id.clone();
        let stderr_handle = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                warn!(server_id = %stderr_server_id, stderr = %line, "mcp peripheral stderr");
            }
        });

        // Dedicated stdin writer.
        let (writer_tx, mut writer_rx) = mpsc::channel::<String>(WRITER_CHANNEL_CAPACITY);
        let writer_server_id = server_id.clone();
        let writer_handle = tokio::spawn(async move {
            while let Some(line) = writer_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    debug!(server_id = %writer_server_id, "stdio writer closed");
                    break;
                }
            }
            let _ = stdin.shutdown().await;
        });

        // Dedicated stdout reader + DashMap multiplexer.
        let reader_in_flight = Arc::clone(&shared.in_flight);
        let reader_server_id = server_id.clone();
        let mut reader_handle = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                match decode_response(&line) {
                    Ok(resp) => {
                        if let Some(id) = resp.id {
                            if let Some((_, tx)) = reader_in_flight.remove(&id) {
                                let _ = tx.send(Ok(resp));
                            } else {
                                debug!(server_id = %reader_server_id, id, "unmatched JSON-RPC response id");
                            }
                        } else {
                            debug!(server_id = %reader_server_id, "ignored server-initiated MCP notification");
                        }
                    }
                    Err(err) => {
                        warn!(server_id = %reader_server_id, error = %err, "failed to parse JSON-RPC line from stdout");
                    }
                }
            }
        });

        let handshake_timeout = Duration::from_millis(shared.config.limits.default_timeout_ms);
        let handshake_res = tokio::select! {
            res = run_handshake(&shared, &writer_tx, handshake_timeout) => Some(res),
            _ = shutdown_rx.changed() => None,
        };

        let tools = match handshake_res {
            None => {
                drop(writer_tx);
                graceful_teardown(
                    &shared,
                    &mut child,
                    pid,
                    shutdown_grace_ms,
                    writer_handle,
                    reader_handle,
                    stderr_handle,
                )
                .await;
                break;
            }
            Some(Ok(tools)) => tools,
            Some(Err(err)) => {
                warn!(server_id = %server_id, error = %err, "MCP handshake failed");
                drop(writer_tx);
                abort_child(
                    &shared,
                    &mut child,
                    pid,
                    writer_handle,
                    reader_handle,
                    stderr_handle,
                )
                .await;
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
        *shared.active_writer.write().await = Some(writer_tx.clone());
        shared.publish_ready_with_tools(tools).await;
        info!(server_id = %server_id, pid, "stdio MCP peripheral READY");

        let shutdown_requested = tokio::select! {
            changed = shutdown_rx.changed() => changed.is_ok() && *shutdown_rx.borrow(),
            status = child.wait() => {
                warn!(server_id = %server_id, pid, ?status, "stdio MCP peripheral exited unexpectedly");
                false
            }
            _ = &mut reader_handle => {
                warn!(server_id = %server_id, pid, "stdio MCP peripheral stdout hit EOF");
                false
            }
        };

        drop(writer_tx);

        if shutdown_requested {
            graceful_teardown(
                &shared,
                &mut child,
                pid,
                shutdown_grace_ms,
                writer_handle,
                reader_handle,
                stderr_handle,
            )
            .await;
            break;
        }

        abort_child(
            &shared,
            &mut child,
            pid,
            writer_handle,
            reader_handle,
            stderr_handle,
        )
        .await;
        shared.failure_count.fetch_add(1, Ordering::AcqRel);
        shared.set_state(PeripheralState::Backoff).await;

        if sleep_or_shutdown(&mut shutdown_rx, backoff_ms).await {
            shared.set_state(PeripheralState::Stopped).await;
            break;
        }
        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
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
