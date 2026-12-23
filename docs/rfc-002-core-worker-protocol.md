# RFC-002: Core Worker Protocol, L1 Assembly & Output Contracts

* **Status:** Implemented (v0.2)
* **Version:** `0.1.0`
* **Target Milestone:** `v0.1 — RFC & Architecture Spec`
* **Depends On:** `RFC-001 (Core Runtime Architecture)`
* **Core Components:** Heterogeneous Core Registration, Heartbeat & Lease Reaper, Deterministic L1 Window Assembly, Structured Output Contracts

---

## 1. Abstract

In `silicore`, model workers ("cores") are stateless, bounded execution units. A core never inspects the global task graph, never routes downstream work, and never communicates directly with external MCP servers. Instead, the kernel dispatches a self-contained **L1 Execution Frame** to a core, and the core returns a strictly typed **Worker Execution Result** containing either version-ready output artifacts or asynchronous MCP peripheral requests.

This RFC defines the wire contracts between the kernel daemon and heterogeneous core pools, the liveness and fault-reclamation protocol, the deterministic algorithm for assembling L1 prompts within strict token ceilings, and the structured output schema enforced upon inference completion.

---

## 2. Heterogeneous Core Pool Registration

`silicore` models compute heterogeneity after asymmetric multi-processing (e.g., ARM `big.LITTLE`). Worker processes register themselves into capability-partitioned pools so the scheduler can match task complexity and latency requirements to appropriate models without LLM routing overhead.

### 2.1 Registration Handshake (`POST /v1/cores/register`)

When a worker process boots, it announces its capability class, concurrency capacity (SMT thread slots), L1 context ceiling, and unit token pricing:

```json
{
  "worker_id": "019b4b20-1a4f-7000-8000-000000000042",
  "capability": "reasoning",
  "provider": "anthropic",
  "model_id": "claude-sonnet-4-6",
  "max_concurrent_threads": 8,
  "max_l1_tokens": 32768,
  "reserved_output_tokens": 4096,
  "pricing": {
    "input_usd_per_1m": 3.00,
    "cached_input_usd_per_1m": 0.30,
    "output_usd_per_1m": 15.00
  },
  "supported_features": {
    "strict_json_schema": true,
    "tool_calling": true,
    "prompt_caching": true
  }
}
```

### 2.2 Registration Validation Rules

The kernel rejects registration (`422 Unprocessable Entity`) if any invariant fails:
1. `capability` MUST match a valid `CapabilityClass` (`reasoning`, `fast_extract`, `code_gen`, `mcp_io`, `local_embed`).
2. `max_concurrent_threads` MUST be $\ge 1$ and $\le 256$.
3. `max_l1_tokens - reserved_output_tokens` MUST be $\ge 2048$ tokens to guarantee room for system headers, task instructions, and at least one L3 memory slice.
4. `pricing` fields MUST be non-negative finite numbers so `global_budget.max_cost_usd` enforcement remains deterministic.

### 2.3 Core Registry Redis Keyspace

Upon admission, the kernel populates the core registry in Redis:

```text
silicore:cores:pool:{capability}          -> Set of registered worker_id strings
silicore:core:{worker_id}:meta            -> Hash {
                                               capability, provider, model_id,
                                               max_threads, active_threads,
                                               max_l1_tokens, reserved_output_tokens,
                                               input_usd_per_1m, cached_input_usd_per_1m,
                                               output_usd_per_1m, drain_mode, registered_at_ms
                                             }
silicore:core:{worker_id}:lease           -> String "1" with PX = 6000 (auto-expiring TTL)
silicore:core:{worker_id}:affinity        -> List (capped at 16 recent job_ids for prefix cache locality)
```

---

## 3. Heartbeats, Leases & Fault Recovery

Because worker cores run as independent processes (local or remote), network partitions or OOM kills can orphan active tasks. `silicore` uses short-TTL leases backed by periodic heartbeats to detect dead cores within seconds.

### 3.1 Heartbeat Protocol (`POST /v1/cores/{worker_id}/heartbeat`)

* **Heartbeat Interval:** `2000 ms`
* **Lease TTL (`PX`):** `6000 ms` (3 missed heartbeats trigger eviction)

```json
{
  "worker_id": "019b4b20-1a4f-7000-8000-000000000042",
  "timestamp_ms": 1798023184000,
  "active_threads": 3,
  "drain_mode": false,
  "health": {
    "upstream_error_rate_1m": 0.0,
    "avg_ttft_ms": 410
  }
}
```

### 3.2 Graceful Draining (`drain_mode`)

When a worker receives `SIGTERM` or enters maintenance, it sets `drain_mode: true` in its heartbeat:
* The scheduler immediately stops dispatching new `READY` tasks to that `worker_id`.
* In-flight threads continue executing until they reach `COMPLETED`, `SUSPENDED_IO`, or `RETRY_WAIT`.
* Once `active_threads == 0`, the worker calls `DELETE /v1/cores/{worker_id}` and exits cleanly.

### 3.3 Dead-Core Reaper Loop

A background kernel task runs every `1000 ms` to detect expired leases:
1. Scan registered `worker_id`s across `silicore:cores:pool:*`.
2. If `EXISTS silicore:core:{worker_id}:lease == 0`:
   * Remove `worker_id` from `silicore:cores:pool:{capability}`.
   * Find all tasks in state `RUNNING` where `task.worker_id == worker_id`.
   * For each orphaned task:
     * Clear `task.worker_id`.
     * Increment `task.attempt`.
     * If `task.attempt < retry_policy.max_attempts`, transition to `RETRY_WAIT` with exponential backoff (`backoff_ms * 2^(attempt - 1)`).
     * Otherwise, transition to terminal `FAILED` and cascade `CANCELLED` to downstream dependents.

---

## 4. L1 Context Window Assembly Algorithm

The L1 Assembler acts as the kernel's **Memory Management Unit (MMU)**. Before any task enters `RUNNING`, the MMU constructs a deterministic prompt frame from bounded L3/RAM slices, preventing context bloat and capturing exact artifact versions for optimistic concurrency control (`RFC-001 §4.3`).

### 4.1 Token Budget Partitioning

For a task $T$ assigned to worker core $W$, the available token budget for dynamic memory slices is strictly bounded:

$$B_{\text{slices}} = W.\text{max\_l1\_tokens} - \left( W.\text{reserved\_output\_tokens} + B_{\text{sys}} + B_{\text{instr}} + B_{\text{tools}} + B_{\text{cont}} \right)$$

Where:
* $B_{\text{sys}}$: Fixed kernel framing header and output contract schema tokens.
* $B_{\text{instr}}$: Token count of `T.instruction`.
* $B_{\text{tools}}$: Token count of allowlisted MCP tool JSON schemas matching `T.mcp_permissions`.
* $B_{\text{cont}}$: Token count of prior assistant/tool messages if resuming from `SUSPENDED_IO` (`0` on initial attempt).

If $B_{\text{slices}} < 0$, the task cannot fit on core $W$ and fails admission for that pool with `ERR_L1_OVERFLOW`.

### 4.2 Deterministic Assembly Procedure

```text
FUNCTION assemble_l1_frame(job_id, task, worker) -> Result<L1Frame, AssemblyError>:
    1. static_tokens = count_tokens(SYSTEM_HEADER)
                     + count_tokens(task.instruction)
                     + count_tokens(resolve_mcp_schemas(task.mcp_permissions))
                     + count_tokens(load_continuation_frame(job_id, task.id))

    2. remaining_budget = worker.max_l1_tokens - worker.reserved_output_tokens - static_tokens
       IF remaining_budget < 0:
           RETURN Err(AssemblyError::ContextBudgetExceeded)

    3. read_versions = {}
       resolved_slices = []

    4. FOR slice_ref IN task.memory_reads:   // Iterated in deterministic DAG array order
           meta = redis.hgetall("silicore:job:{job_id}:mem:{slice_ref.key}")
           IF meta IS EMPTY:
               IF slice_ref.required:
                   RETURN Err(AssemblyError::MissingRequiredSlice(slice_ref.key))
               CONTINUE

           read_versions[slice_ref.key] = meta.version
           raw_payload = IF meta.tier == "RAM" THEN
                             postgres.fetch_artifact(job_id, slice_ref.key, meta.version)
                         ELSE
                             meta.payload

           slice_cap = min(slice_ref.max_tokens, remaining_budget)
           IF slice_cap <= 0:
               BREAK

           bounded_text = enforce_token_cap(raw_payload, slice_cap, meta.version)
           used_tokens = count_tokens(bounded_text)
           remaining_budget -= used_tokens

           resolved_slices.append(L1Slice {
               key: slice_ref.key,
               version: meta.version,
               content: bounded_text
           })

    5. expected_write_versions = {}
       FOR out_key IN task.memory_writes:
           ver = redis.hget("silicore:job:{job_id}:mem:{out_key}", "version")
           expected_write_versions[out_key] = ver.unwrap_or(0)

    6. RETURN Ok(L1Frame {
           job_id,
           task_id: task.id,
           attempt: task.attempt,
           instruction: task.instruction,
           slices: resolved_slices,
           allowed_tools: resolve_mcp_schemas(task.mcp_permissions),
           continuation: load_continuation_frame(job_id, task.id),
           read_versions,
           expected_write_versions,
           max_output_tokens: worker.reserved_output_tokens
       })
```

### 4.3 Deterministic Truncation Rule (`enforce_token_cap`)

When `count_tokens(raw_payload) > slice_cap`, the MMU MUST NOT drop the artifact silently. Unless semantic chunking is configured on the node, it preserves the **first 60%** and **last 40%** of `slice_cap` tokens separated by an explicit metadata marker:

```text
... [SILICORE_MMU_TRUNCATED: omitted 4,120 tokens of key="deps.manifest_summary" v2] ...
```

This guarantees headers/schemas at the top and summaries/conclusions at the bottom remain visible to the model while strictly respecting `max_l1_tokens`.

### 4.4 Dispatch-to-Commit Sequence

```mermaid
sequenceDiagram
    participant Sched as OS Scheduler
    participant MMU as L1 Assembler (MMU)
    participant L3 as Redis L3 / Postgres RAM
    participant Core as Worker Core (LLM)

    Sched->>MMU: Claim READY task for Core W
    MMU->>L3: Fetch memory_reads + current versions
    L3-->>MMU: Versioned slices (page-in from RAM if needed)
    MMU->>MMU: Enforce per-slice & max_l1_tokens caps
    MMU->>Core: Dispatch L1Frame (state -> RUNNING)
    Core->>Core: Execute bounded model inference
    alt Emits MCP Tool Call
        Core-->>Sched: WorkerExecutionResult::McpToolCall
        Sched->>L3: Save continuation frame
        Sched->>Sched: Release Core W slot (state -> SUSPENDED_IO)
    else Emits Final Artifacts
        Core-->>Sched: WorkerExecutionResult::FinalOutput
        Sched->>L3: Atomic Lua CAS commit (expected_write_versions)
        L3-->>Sched: COMMIT OK (state -> COMPLETED)
    end
```

---

## 5. Structured Output Contracts

Worker cores MUST normalize provider-specific LLM responses into a single deterministic `WorkerExecutionResult` envelope before returning control to the kernel. Free-form text responses outside this contract are rejected.

### 5.1 Result Envelope Schema

```json
{
  "$schema": "[https://json-schema.org/draft/2020-12/schema](https://json-schema.org/draft/2020-12/schema)",
  "$id": "[https://github.com/silicore/silicore/schemas/worker-result.schema.json](https://github.com/silicore/silicore/schemas/worker-result.schema.json)",
  "title": "WorkerExecutionResult",
  "type": "object",
  "required": ["job_id", "task_id", "worker_id", "attempt", "outcome", "usage"],
  "additionalProperties": false,
  "properties": {
    "job_id": { "type": "string", "format": "uuid" },
    "task_id": { "type": "string" },
    "worker_id": { "type": "string", "format": "uuid" },
    "attempt": { "type": "integer", "minimum": 1 },
    "usage": {
      "type": "object",
      "required": ["prompt_tokens", "cached_tokens", "completion_tokens", "latency_ms"],
      "additionalProperties": false,
      "properties": {
        "prompt_tokens": { "type": "integer", "minimum": 0 },
        "cached_tokens": { "type": "integer", "minimum": 0 },
        "completion_tokens": { "type": "integer", "minimum": 0 },
        "latency_ms": { "type": "integer", "minimum": 0 }
      }
    },
    "outcome": {
      "oneOf": [
        {
          "type": "object",
          "required": ["type", "artifacts"],
          "additionalProperties": false,
          "properties": {
            "type": { "const": "FINAL_OUTPUT" },
            "artifacts": {
              "type": "object",
              "description": "Map of artifact_key -> structured value. Keys MUST match task.memory_writes.",
              "additionalProperties": true
            }
          }
        },
        {
          "type": "object",
          "required": ["type", "tool_calls", "assistant_message"],
          "additionalProperties": false,
          "properties": {
            "type": { "const": "MCP_TOOL_CALL" },
            "assistant_message": {
              "type": "object",
              "description": "Opaque provider assistant turn preserved in the continuation frame."
            },
            "tool_calls": {
              "type": "array",
              "minItems": 1,
              "items": {
                "type": "object",
                "required": ["call_id", "server", "tool", "arguments"],
                "additionalProperties": false,
                "properties": {
                  "call_id": { "type": "string" },
                  "server": { "type": "string" },
                  "tool": { "type": "string" },
                  "arguments": { "type": "object" }
                }
              }
            }
          }
        },
        {
          "type": "object",
          "required": ["type", "error_code", "message", "retryable"],
          "additionalProperties": false,
          "properties": {
            "type": { "const": "EXECUTION_ERROR" },
            "error_code": {
              "type": "string",
              "enum": [
                "RATE_LIMITED",
                "CONTEXT_OVERFLOW",
                "SCHEMA_VIOLATION",
                "UPSTREAM_TIMEOUT",
                "MODEL_REFUSAL"
              ]
            },
            "message": { "type": "string" },
            "retryable": { "type": "boolean" }
          }
        }
      ]
    }
  }
}
```

### 5.2 Kernel Contract Enforcement Rules

Upon receiving `WorkerExecutionResult`, the kernel executes four deterministic checks in order:

1. **Accounting & Budget Gate:**
   * Compute exact turn spend from `usage` and the core's registered `pricing`:
     $$\text{cost\_usd} = \frac{(\text{prompt} - \text{cached}) \cdot P_{\text{in}} + \text{cached} \cdot P_{\text{cached}} + \text{completion} \cdot P_{\text{out}}}{1{,}000{,}000}$$
   * Atomically increment `tokens_used` and `cost_usd` in `silicore:job:{job_id}:meta`.
   * If `tokens_used > global_budget.max_tokens` or `cost_usd > global_budget.max_cost_usd`, abort the job immediately (`CANCELLED` across all non-terminal nodes).
2. **Write-Set Completeness (`FINAL_OUTPUT`):**
   * Every key declared in `task.memory_writes` MUST be present in `outcome.artifacts`, and no undeclared keys are permitted.
   * Missing or extra keys are treated as `SCHEMA_VIOLATION` (`retryable: true`), incrementing `attempt` and triggering `retry_policy.escalate_capability` if configured.
3. **Permission Pre-Check (`MCP_TOOL_CALL`):**
   * Every `(server, tool)` pair in `outcome.tool_calls` MUST match an entry in `task.mcp_permissions` (supporting wildcard tool suffixes like `filesystem:*`).
   * Unauthorized tool calls are rejected immediately without touching the MCP bus and transition the task to `FAILED` (`ERR_MCP_PERMISSION_DENIED`).
4. **Atomic CAS Commit:**
   * Valid `FINAL_OUTPUT` artifacts are committed via the `RFC-001 §4.3` Lua CAS script using `expected_write_versions` captured during L1 assembly.

---

## 6. Implementation Checklist (`v0.1` $\rightarrow$ `v0.2`)

- [x] Define heterogeneous core pool registration schema and Redis keyspace (`RFC-002 §2`).
- [x] Define heartbeat intervals, lease TTLs, graceful draining, and dead-core reaper rules (`RFC-002 §3`).
- [x] Define deterministic L1 context window budget partitioning and truncation rules (`RFC-002 §4`).
- [x] Define `WorkerExecutionResult` structured output contract and kernel budget gate (`RFC-002 §5`).
- [x] Extract `schemas/worker-result.schema.json` alongside `schemas/task-dag.schema.json`.
- [x] Draft `docs/rfc-003-mcp-bus-and-security.md` covering MCP transport lifecycle, rate limiting, and `SUSPENDED_IO` resumption.