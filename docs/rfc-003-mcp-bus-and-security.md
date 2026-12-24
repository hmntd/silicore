# RFC-003: MCP System Bus, Security Boundaries & `SUSPENDED_IO` Protocol

* **Status:** Implemented
* **Version:** `0.1.0`
* **Target Milestone:** `v0.1 — RFC & Architecture Spec`
* **Depends On:** `RFC-001 (Core Runtime Architecture)`, `RFC-002 (Core Worker Protocol)`
* **Core Components:** MCP Transport Lifecycle (`stdio` / `SSE`), Kernel-Level Rate Limiting & Circuit Breakers, Capability-Based Security Enforcement, `SUSPENDED_IO` Continuation Frames

---

## 1. Abstract

In `silicore`, Model Context Protocol (MCP) servers act as **hardware peripherals** connected over a kernel-managed **System I/O Bus**. Worker cores never open direct sockets, spawn subprocesses, or hold external API credentials. Instead, cores emit declarative `MCP_TOOL_CALL` intents (`RFC-002 §5.1`), immediately yield their execution slot, and allow the kernel bus controller to authenticate, rate-limit, execute, and correlate peripheral I/O asynchronously.

This RFC specifies the peripheral transport lifecycle (`stdio` and `SSE`), multi-layer rate limiting and circuit-breaking controls, zero-trust permission enforcement, and the exact Redis-backed `SUSPENDED_IO` continuation frame protocol that enables SMT-style thread suspension without blocking compute cores.

---

## 2. Peripheral Registry & Transport Lifecycle

The kernel manages MCP peripherals through a static manifest (`silicore.mcp.toml` or JSON config) loaded at daemon startup and dynamically reloadable via `POST /v1/mcp/reload`.

### 2.1 Peripheral Configuration Contract

```json
{
  "servers": [
    {
      "server_id": "filesystem",
      "transport": {
        "type": "stdio",
        "command": "/usr/local/bin/mcp-server-filesystem",
        "args": ["--root", "/var/lib/silicore/workspaces"],
        "env_allowlist": ["PATH", "HOME"],
        "working_dir": "/var/lib/silicore/workspaces"
      },
      "limits": {
        "max_concurrent_calls": 16,
        "requests_per_second": 50,
        "burst": 20,
        "default_timeout_ms": 5000,
        "max_response_bytes": 16384
      },
      "circuit_breaker": {
        "failure_threshold": 5,
        "window_ms": 30000,
        "cooldown_ms": 15000
      }
    },
    {
      "server_id": "osv_api",
      "transport": {
        "type": "sse",
        "endpoint_url": "[https://mcp-osv.internal/sse](https://mcp-osv.internal/sse)",
        "headers_secret_ref": "env:SILICORE_OSV_MCP_HEADERS",
        "connect_timeout_ms": 3000,
        "heartbeat_timeout_ms": 30000
      },
      "limits": {
        "max_concurrent_calls": 8,
        "requests_per_second": 10,
        "burst": 5,
        "default_timeout_ms": 12000,
        "max_response_bytes": 32768
      },
      "circuit_breaker": {
        "failure_threshold": 3,
        "window_ms": 60000,
        "cooldown_ms": 30000
      }
    }
  ]
}
```

### 2.2 Peripheral Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED : Manifest loaded
    DISCONNECTED --> INITIALIZING : Spawn stdio / Open SSE
    INITIALIZING --> READY : JSON-RPC initialize + tools/list OK
    INITIALIZING --> BACKOFF : Handshake timeout or protocol error
    READY --> DEGRADED : Single transport error or slow probes
    READY --> CIRCUIT_OPEN : Failure threshold exceeded
    DEGRADED --> READY : Health probe succeeded
    DEGRADED --> CIRCUIT_OPEN : Failure threshold exceeded
    CIRCUIT_OPEN --> HALF_OPEN : Cooldown elapsed
    HALF_OPEN --> READY : Probe call succeeded
    HALF_OPEN --> CIRCUIT_OPEN : Probe call failed
    BACKOFF --> INITIALIZING : Reconnect timer elapsed
    READY --> DRAINING : Reload or SIGTERM
    DRAINING --> STOPPED : In-flight calls == 0
    STOPPED --> [*]
```

### 2.3 Transport-Specific Rules

#### A. Local Subprocess (`stdio`)
* **Framing:** Newline-delimited JSON-RPC 2.0 over `stdin`/`stdout`. Every byte emitted on `stderr` is captured by the kernel structured logger and never parsed as protocol traffic.
* **Multiplexing:** The kernel assigns a monotonic integer JSON-RPC `id` per in-flight call and correlates responses via an in-memory `DashMap<u64, oneshot::Sender<JsonRpcResponse>>`.
* **Process Supervision:** If a `stdio` child exits unexpectedly, all in-flight calls fail immediately with `ERR_MCP_TRANSPORT_BROKEN` (retryable), and the supervisor restarts the child with exponential backoff (`250 ms` to `10000 ms` cap).
* **Hard Teardown:** During shutdown or `DRAINING` timeout, the kernel sends `SIGTERM`, waits `3000 ms`, and sends `SIGKILL` to the process group to prevent orphan leaks.

#### B. Remote HTTP (`SSE` / Server-Sent Events)
* **Handshake:** Open `GET <endpoint_url>` (`Accept: text/event-stream`), read the `endpoint` event carrying the session POST URI, then send JSON-RPC `initialize`, `notifications/initialized`, and `tools/list`.
* **Keepalive:** If no SSE frame or comment ping arrives within `heartbeat_timeout_ms`, the kernel treats the stream as half-open, tears down the connection, fails in-flight requests as retryable, and re-initializes.
* **Credential Injection:** Auth headers (`Authorization`, API keys) are resolved exclusively inside the kernel from `headers_secret_ref` and never serialized into L1 frames, L3 memory, or telemetry events.

### 2.4 Tool Schema Discovery & Caching

Upon reaching `READY`, the bus controller calls `tools/list` and caches normalized tool definitions in Redis:

```text
silicore:mcp:server:{server_id}:state    -> Hash { status, transport, last_probe_ms, failure_count }
silicore:mcp:server:{server_id}:tools    -> Hash { "{tool_name}" -> JSON Schema + description }
```

The L1 Assembler (`RFC-002 §4.1`) reads *only* the cached schemas matching `task.mcp_permissions` when calculating $B_{\text{tools}}$—preventing irrelevant peripheral schemas from bloating worker context windows.

---

## 3. Kernel-Level Rate Limiting & Backpressure

Because dozens of parallel model cores can fan out tool calls simultaneously, the MCP bus enforces centralized concurrency and rate controls before any request leaves the kernel.

### 3.1 Three-Tier Protection Stack

Every outbound call `(server_id, tool_name)` passes through three deterministic gates in order:

1. **Circuit Breaker Gate (In-Memory):**
   * If server state is `CIRCUIT_OPEN`, reject immediately with `ERR_MCP_CIRCUIT_OPEN` without queuing.
   * In `HALF_OPEN`, permit exactly `1` probe call; queue or defer all other calls.
2. **Concurrency Semaphore (Per-Server):**
   * Bounded `tokio::sync::Semaphore` initialized to `limits.max_concurrent_calls`.
   * Prevents slow peripherals from saturating file descriptors, remote API connection pools, or subprocess stdin buffers.
3. **Distributed Token Bucket (Redis Lua):**
   * Enforces `limits.requests_per_second` and `limits.burst` across multi-instance kernel deployments using an atomic Redis Lua token bucket keyed by `silicore:mcp:ratelimit:{server_id}`.

### 3.2 Atomic Token Bucket Script

```lua
-- KEYS[1]: silicore:mcp:ratelimit:{server_id}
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

return { 1, 0 } -- PERMITTED
```

If throttled, the bus controller sleeps asynchronously up to `min(wait_ms, remaining_task_timeout_ms)` while the worker core remains free to run other tasks—never blocking a compute thread on rate-limit delays.

---

## 4. Security & Permission Enforcement

`silicore` treats every LLM output—including tool arguments—as **untrusted user-space input**. Security is enforced strictly at the kernel boundary.

### 4.1 Default-Deny Allowlist (`mcp_permissions`)

A task has **zero** peripheral access unless explicitly granted in `TaskNode.mcp_permissions` (`RFC-001 §2.1`).

* **Exact Match:** `filesystem:read_file` grants access only to tool `read_file` on server `filesystem`.
* **Server Wildcard:** `filesystem:*` grants access to all discovered tools on `filesystem`, excluding any tool tagged `requires_explicit_grant: true` (e.g., destructive writes or shell execution) in the kernel manifest.
* **Violation Handling:** Any attempt to call an unauthorized `(server, tool)` pair is logged as a security audit event and immediately fails the task with `ERR_MCP_PERMISSION_DENIED` (`non-retryable`).

### 4.2 Strict Input Schema Validation

Before dispatching `tools/call` over `stdio` or `SSE`, the bus validates `tool_call.arguments` against the cached JSON Schema from `tools/list`:
* **Type/Required/AdditionalProperties Mismatch:** Rejected before hitting the peripheral. Rather than failing the entire job immediately, the bus synthesizes a structured tool error response (`isError: true`, detailing the exact JSON pointer violation) so the resumed core can self-correct on the next turn (bounded by `max_io_rounds`).

### 4.3 Subprocess Isolation & Secret Hygiene

* **Environment Scrubbing:** `stdio` servers inherit *only* variables listed in `env_allowlist` plus explicit server-scoped secrets—never the full kernel environment (`REDIS_URL`, `DATABASE_URL`, or LLM API keys).
* **Response Sanitization & Sizing:**
  * Every MCP response exceeding `limits.max_response_bytes` is automatically paged out to L3/RAM under an ephemeral artifact key `sys.mcp_spill.{task_id}.{call_id}`.
  * The continuation frame receives a bounded preview (first 4 KB) plus the pointer URI so a verbose peripheral cannot trigger `CONTEXT_OVERFLOW` when the task resumes.

---

## 5. `SUSPENDED_IO` Continuation Frame Protocol

To achieve SMT-style concurrency, a worker core MUST release its execution slot the instant it returns `WorkerExecutionResult::McpToolCall`. The kernel persists all suspended execution state in Redis and drives tool calls in parallel.

### 5.1 Redis Keyspace for Suspended I/O

```text
silicore:job:{job_id}:cont:{task_id}       -> Hash {
                                                round, max_io_rounds,
                                                turns_json,
                                                suspended_at_ms,
                                                deadline_ms
                                              }
silicore:job:{job_id}:io:{task_id}:pending -> Set of unresolved call_id strings
silicore:job:{job_id}:io:{task_id}:results -> Hash { "{call_id}" -> serialized ToolResultEnvelope }
```

### 5.2 Continuation Turn Schema (`turns_json`)

`turns_json` stores an ordered array of provider-neutral continuation entries appended to the base L1 prompt (`RFC-002 §4.1`, contributing to $B_{\text{cont}}$) when the task resumes:

```json
[
  {
    "round": 1,
    "assistant_message": {
      "role": "assistant",
      "content": null,
      "tool_calls": [
        {
          "call_id": "call_01A",
          "server": "filesystem",
          "tool": "read_file",
          "arguments": { "path": "Cargo.toml" }
        },
        {
          "call_id": "call_01B",
          "server": "filesystem",
          "tool": "read_file",
          "arguments": { "path": "package.json" }
        }
      ]
    },
    "tool_results": [
      {
        "call_id": "call_01A",
        "status": "OK",
        "latency_ms": 14,
        "truncated": false,
        "spill_key": null,
        "content": "[package]\nname = \"silicore\"..."
      },
      {
        "call_id": "call_01B",
        "status": "ERROR",
        "error_code": "ERR_MCP_TOOL_ERROR",
        "latency_ms": 6,
        "truncated": false,
        "spill_key": null,
        "content": "ENOENT: package.json not found"
      }
    ]
  }
]
```

### 5.3 Fan-Out / Fan-In Barrier & Resumption Flow

```mermaid
sequenceDiagram
    participant Core as Worker Core
    participant Sched as OS Scheduler
    participant Redis as Redis (L3 + RunQ)
    participant Bus as MCP Bus Controller
    participant Periph as MCP Peripherals

    Core-->>Sched: WorkerExecutionResult::McpToolCall (call_01A, call_01B)
    Sched->>Sched: Verify mcp_permissions + round <= max_io_rounds
    Sched->>Redis: Persist cont:{task_id} + SADD io:{task_id}:pending (01A, 01B)
    Sched->>Sched: Release Core slot (state -> SUSPENDED_IO)
    par Async Fan-Out
        Bus->>Periph: tools/call (call_01A)
        Bus->>Periph: tools/call (call_01B)
    end
    Periph-->>Bus: Result 01A
    Bus->>Redis: HSET io:results 01A + SREM io:pending 01A (SCARD == 1)
    Periph-->>Bus: Result 01B
    Bus->>Redis: HSET io:results 01B + SREM io:pending 01B (SCARD == 0)
    Note over Bus,Redis: Barrier reached (0 pending calls)
    Bus->>Redis: Append tool_results to cont:{task_id}
    Bus->>Redis: ZADD runq:{capability} with priority = min(255, priority + 16)
    Note over Sched: State -> READY (resumes on next free core)
```

### 5.4 Safeguards & Failure Semantics

1. **Infinite Tool-Loop Protection (`max_io_rounds`):**
   * Default limit is `8` I/O suspension rounds per task attempt. If a model emits another `MCP_TOOL_CALL` when `round == max_io_rounds`, the kernel transitions the task to `RETRY_WAIT` with `ERR_MAX_IO_ROUNDS_EXCEEDED` (eligible for `escalate_capability`).
2. **Partial Failure Semantics:**
   * In a multi-tool batch (`call_01A` succeeds, `call_01B` returns a peripheral application error like `ENOENT`), the barrier still completes normally and feeds both results back to the model so it can adapt.
   * Only **infrastructure faults** (`ERR_MCP_TRANSPORT_BROKEN`, `ERR_MCP_CIRCUIT_OPEN`, or hard I/O timeout) abort the batch and transition the task to `RETRY_WAIT`.
3. **Suspended Timeout Sweeper:**
   * A kernel background loop scans tasks in `SUSPENDED_IO` every `1000 ms`. If `now_ms > cont.deadline_ms` (derived from `task.timeout_ms`), it cancels unresolved in-flight requests, clears `io:{task_id}:*`, and transitions the task to `RETRY_WAIT` (`ERR_MCP_IO_TIMEOUT`).
4. **Atomic Cleanup on Terminal State:**
   * When a task reaches `COMPLETED`, `FAILED`, or `CANCELLED`, the kernel deletes `cont:{task_id}` and `io:{task_id}:*` to keep Redis memory bounded.

---

## 6. Implementation Checklist (`v0.1` $\rightarrow$ `v0.3`)

- [x] Define MCP peripheral manifest and lifecycle state machine (`RFC-003 §2`).
- [x] Define 3-tier rate limiting (circuit breaker, semaphore, Redis Lua token bucket) (`RFC-003 §3`).
- [x] Define default-deny `mcp_permissions`, argument schema validation, and response spill rules (`RFC-003 §4`).
- [x] Define `SUSPENDED_IO` continuation frames and parallel fan-out/fan-in barrier (`RFC-003 §5`).
- [x] Extract `schemas/mcp-bus-config.schema.json` for manifest validation at daemon boot.
- [x] Draft `docs/rfc-004-telemetry-and-benchmarks.md` to finalize the `v0.1` specification suite.