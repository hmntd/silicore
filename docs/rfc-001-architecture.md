# RFC-001: Silicore Core Runtime Architecture

* **Status:** Implemented (v0.2)
* **Version:** `0.1.0`
* **Target Milestone:** `v0.1 — RFC & Architecture Spec`
* **Core Components:** Task DAG Schema, Deterministic Scheduler State Machine, Versioned L3 Memory Protocol

---

## 1. Abstract

`silicore` decouples **control** from **cognition** in multi-agent AI execution. Rather than relying on an expensive, non-deterministic Manager LLM to route messages, track state, and poll tools, `silicore` uses a one-shot planner to compile an incoming goal into a structured **Directed Acyclic Graph (DAG)** and delegates all runtime execution to a deterministic kernel daemon.

The kernel treats specialized LLMs as **heterogeneous compute cores**, context windows as **private L1 caches**, Redis as a **versioned L3 shared cache**, PostgreSQL as **persistent RAM**, and Model Context Protocol (MCP) servers as a **non-blocking system I/O bus**.

---

## 2. Task DAG Specification

An incoming user goal is compiled once into an immutable DAG $G = (V, E)$, where each vertex $v \in V$ is an atomic `TaskNode` and each directed edge $(u, v) \in E$ represents a data or control dependency (`v.depends_on` includes `u.id`).

### 2.1 Task DAG JSON Schema (Draft 2020-12)

```json
{
  "$schema": "[https://json-schema.org/draft/2020-12/schema](https://json-schema.org/draft/2020-12/schema)",
  "$id": "[https://github.com/silicore/silicore/schemas/task-dag.schema.json](https://github.com/silicore/silicore/schemas/task-dag.schema.json)",
  "title": "SilicoreTaskDAG",
  "type": "object",
  "required": ["job_id", "goal", "global_budget", "nodes"],
  "additionalProperties": false,
  "properties": {
    "job_id": {
      "type": "string",
      "format": "uuid",
      "description": "Globally unique job identifier (UUIDv7 recommended for time-ordering)."
    },
    "goal": {
      "type": "string",
      "minLength": 1,
      "description": "Original natural-language objective."
    },
    "global_budget": {
      "type": "object",
      "required": ["max_tokens", "max_wall_time_ms", "max_cost_usd"],
      "additionalProperties": false,
      "properties": {
        "max_tokens": { "type": "integer", "minimum": 100 },
        "max_wall_time_ms": { "type": "integer", "minimum": 1000 },
        "max_cost_usd": { "type": "number", "minimum": 0.001 }
      }
    },
    "nodes": {
      "type": "array",
      "minItems": 1,
      "items": {
        "$ref": "#/$defs/TaskNode"
      }
    }
  },
  "$defs": {
    "MemorySliceRef": {
      "type": "object",
      "required": ["key", "max_tokens"],
      "additionalProperties": false,
      "properties": {
        "key": {
          "type": "string",
          "pattern": "^[a-z0-9_.:-]+$",
          "description": "Logical artifact key in L3/RAM."
        },
        "max_tokens": {
          "type": "integer",
          "minimum": 64,
          "description": "Hard L1 injection cap for this slice."
        },
        "required": {
          "type": "boolean",
          "default": true
        }
      }
    },
    "RetryPolicy": {
      "type": "object",
      "required": ["max_attempts", "backoff_ms"],
      "additionalProperties": false,
      "properties": {
        "max_attempts": { "type": "integer", "minimum": 1, "maximum": 10 },
        "backoff_ms": { "type": "integer", "minimum": 50 },
        "escalate_capability": {
          "type": "string",
          "enum": ["reasoning", "code_gen", "fast_extract", "local_embed"],
          "description": "Optional stronger core class to promote this task to after repeated failures."
        }
      }
    },
    "TaskNode": {
      "type": "object",
      "required": [
        "id",
        "capability",
        "priority",
        "depends_on",
        "instruction",
        "memory_reads",
        "memory_writes",
        "timeout_ms"
      ],
      "additionalProperties": false,
      "properties": {
        "id": {
          "type": "string",
          "pattern": "^[a-zA-Z0-9_-]+$"
        },
        "capability": {
          "type": "string",
          "enum": ["reasoning", "fast_extract", "code_gen", "mcp_io", "local_embed"],
          "description": "Target heterogeneous core pool required to execute this node."
        },
        "priority": {
          "type": "integer",
          "minimum": 0,
          "maximum": 255,
          "default": 100,
          "description": "Scheduling priority (0 = lowest, 255 = highest)."
        },
        "depends_on": {
          "type": "array",
          "items": { "type": "string" },
          "uniqueItems": true
        },
        "instruction": {
          "type": "string",
          "minLength": 1,
          "description": "Focused, self-contained system/task directive for the worker core."
        },
        "memory_reads": {
          "type": "array",
          "items": { "$ref": "#/$defs/MemorySliceRef" }
        },
        "memory_writes": {
          "type": "array",
          "items": {
            "type": "string",
            "pattern": "^[a-z0-9_.:-]+$"
          },
          "uniqueItems": true
        },
        "mcp_permissions": {
          "type": "array",
          "items": {
            "type": "string",
            "pattern": "^[a-z0-9_-]+:[a-z0-9_*-]+$"
          },
          "default": [],
          "description": "Allowlisted MCP peripheral calls in server:tool format."
        },
        "timeout_ms": {
          "type": "integer",
          "minimum": 500,
          "default": 30000
        },
        "retry_policy": {
          "$ref": "#/$defs/RetryPolicy",
          "default": { "max_attempts": 2, "backoff_ms": 500 }
        }
      }
    }
  }
}
```

### 2.2 Example DAG Payload

```json
{
  "job_id": "019b4a10-7c2e-7000-8000-000000000001",
  "goal": "Audit repository dependencies for CVEs and generate a prioritized upgrade patch plan.",
  "global_budget": {
    "max_tokens": 45000,
    "max_wall_time_ms": 120000,
    "max_cost_usd": 0.25
  },
  "nodes": [
    {
      "id": "fetch_manifests",
      "capability": "mcp_io",
      "priority": 180,
      "depends_on": [],
      "instruction": "Read Cargo.toml, Cargo.lock, and package.json via the filesystem MCP server and extract exact dependency versions.",
      "memory_reads": [],
      "memory_writes": ["deps.manifest_summary"],
      "mcp_permissions": ["filesystem:read_file", "filesystem:list_directory"],
      "timeout_ms": 10000,
      "retry_policy": { "max_attempts": 2, "backoff_ms": 250 }
    },
    {
      "id": "query_advisories",
      "capability": "fast_extract",
      "priority": 150,
      "depends_on": ["fetch_manifests"],
      "instruction": "Cross-reference extracted dependencies against advisory feeds and output structured CVE records.",
      "memory_reads": [
        { "key": "deps.manifest_summary", "max_tokens": 4000, "required": true }
      ],
      "memory_writes": ["security.cve_findings"],
      "mcp_permissions": ["osv_api:query_batch"],
      "timeout_ms": 15000,
      "retry_policy": {
        "max_attempts": 3,
        "backoff_ms": 500,
        "escalate_capability": "reasoning"
      }
    },
    {
      "id": "synthesize_upgrade_plan",
      "capability": "reasoning",
      "priority": 120,
      "depends_on": ["fetch_manifests", "query_advisories"],
      "instruction": "Produce a minimal, breaking-change-aware upgrade sequence ranked by CVSS severity.",
      "memory_reads": [
        { "key": "deps.manifest_summary", "max_tokens": 3000, "required": true },
        { "key": "security.cve_findings", "max_tokens": 6000, "required": true }
      ],
      "memory_writes": ["report.upgrade_plan"],
      "mcp_permissions": [],
      "timeout_ms": 45000,
      "retry_policy": { "max_attempts": 2, "backoff_ms": 1000 }
    }
  ]
}
```

### 2.3 Validation Rules at Admission

Before admitting a DAG into the kernel, the validator MUST verify:
1. **Acyclicity:** Kahn's algorithm confirms topological sort covers all $\vert{}V\vert{}$ nodes (zero cycles).
2. **Referential Integrity:** Every ID in `depends_on` exists in `nodes`, and every `memory_reads[].key` is produced by at least one upstream ancestor node (or pre-seeded in `job.initial_context`).
3. **Budget Feasibility:** Sum of `memory_reads[].max_tokens` for every node fits within the target core pool's maximum L1 context window.

---

## 3. Deterministic Scheduler State Machine

Every `TaskNode` moves through an explicit, deterministic state machine managed exclusively by the kernel daemon—zero LLM tokens are spent on state transitions or routing.

### 3.1 Task States

| State | Description | Core Held? |
| :--- | :--- | :--- |
| `PENDING` | Admitted to job graph; waiting for `in_degree` (unfinished upstream dependencies) to reach `0`. | No |
| `READY` | All dependencies satisfied; queued in the Redis priority run queue for its target `capability`. | No |
| `RUNNING` | Claimed by a worker core; L1 context assembled and model inference actively streaming. | **Yes** |
| `SUSPENDED_IO` | Core yielded execution after emitting an MCP tool request; awaiting peripheral bus response. | No |
| `RETRY_WAIT` | Task encountered a transient error, timeout, or L3 CAS version conflict; waiting for backoff timer. | No |
| `COMPLETED` | Output committed atomically to L3; downstream `in_degree` counters decremented. | No |
| `FAILED` | Terminal failure after exhausting `retry_policy.max_attempts` or encountering a non-retryable fault. | No |
| `CANCELLED` | Terminal abort triggered by an upstream `FAILED` dependency or `global_budget` exhaustion. | No |

### 3.2 State Transition Diagram

```mermaid
stateDiagram-v2
    [*] --> PENDING : DAG admitted
    PENDING --> READY : in_degree == 0
    READY --> RUNNING : Core claimed task
    RUNNING --> SUSPENDED_IO : Async MCP tool call
    SUSPENDED_IO --> READY : MCP response received
    RUNNING --> COMPLETED : CAS commit succeeded
    RUNNING --> RETRY_WAIT : Transient error or CAS conflict
    RETRY_WAIT --> READY : Backoff elapsed
    RUNNING --> FAILED : Max retries exhausted
    RETRY_WAIT --> FAILED : Budget exceeded
    PENDING --> CANCELLED : Upstream task failed
    READY --> CANCELLED : Job aborted
    COMPLETED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

### 3.3 Dispatch, Affinity, and SMT I/O Suspension

1. **Zero-Token Capability Dispatch:**
   * Ready tasks reside in capability-partitioned priority queues: `silicore:runq:{capability}` scored by `effective_priority = (priority << 32) | (MAX_TS - ready_timestamp_ms)` to prevent starvation while preserving priority order.
   * Each registered worker pool (`CorePool`) advertises its `capability`, `max_concurrent_threads`, and `max_l1_tokens`.
2. **Cache Affinity Routing:**
   * When multiple cores in a pool have free thread slots, the scheduler prefers the core that most recently executed a task from the same `job_id` to maximize provider-side prompt prefix cache hits.
3. **SMT-Style I/O Suspension (`RUNNING -> SUSPENDED_IO`):**
   * If a running model emits one or more MCP tool calls, the worker serializes the lightweight continuation frame (current message turns + pending `tool_call_id`s) into L3, releases its core slot immediately, and transitions the task to `SUSPENDED_IO`.
   * The MCP bus executes the tool calls asynchronously (enforcing `mcp_permissions`, rate limits, and timeouts).
   * Once all pending tool calls for that turn resolve, the bus appends tool results to the continuation frame and re-enqueues the task into `READY` with a temporary priority boost (`min(255, priority + 16)`) so the resumed thread finishes quickly.
4. **Capability Escalation on Failure:**
   * If a task enters `RETRY_WAIT` twice due to schema validation or reasoning errors and `retry_policy.escalate_capability` is configured, the scheduler rewrites `task.capability` to the escalated core pool (e.g., `fast_extract` $\rightarrow$ `reasoning`) before re-enqueuing to `READY`.

---

## 4. Versioned L3 Memory & Coherence Protocol

Parallel worker cores cannot share raw mutable prompts without race conditions or context bloat. `silicore` enforces strict memory tiering and optimistic concurrency control.

### 4.1 Memory Hierarchy

* **L1 Cache (Private Core Context):** Ephemeral prompt buffer constructed right before `RUNNING` starts. Contains *only* `task.instruction` plus truncated/budgeted slices declared in `task.memory_reads`.
* **L3 Cache (Redis Shared State):** Fast, shared, versioned key-value store for active job artifacts.
* **Main Memory / RAM (PostgreSQL + `pgvector`):** Durable storage for large payloads, full audit history, and semantic retrieval when artifacts exceed L3 size limits.

### 4.2 Redis Keyspace Layout

```text
silicore:job:{job_id}:meta                  -> Hash { status, tokens_used, cost_usd, deadline_ms }
silicore:job:{job_id}:deps:{task_id}        -> Integer (remaining upstream in_degree)
silicore:job:{job_id}:task:{task_id}        -> Hash { state, attempt, capability, worker_id, read_versions_json }
silicore:job:{job_id}:mem:{key}             -> Hash { version, writer_task_id, updated_at_ms, token_count, tier, payload }
silicore:runq:{capability}                  -> Sorted Set (score = priority/age, member = "{job_id}:{task_id}")
```

### 4.3 Optimistic Concurrency Control (CAS Commit)

To prevent parallel branches from silently clobbering shared artifacts without taking distributed locks:

1. **Snapshot Read Vector (`L3 -> L1`):**
   * When assembling L1 for `task_id`, the kernel reads each `key` in `memory_reads` and records its current integer version in `read_versions[key] = version`.
   * For every target output `out_key` in `memory_writes`, the kernel also records `expected_write_versions[out_key]` (defaulting to `0` if the key does not exist yet).
2. **Atomic Compare-And-Swap (`L1 -> L3`):**
   * When the core finishes inference, it submits its structured output to the kernel commit handler, which executes an atomic Redis Lua script:

```lua
-- KEYS[1]: silicore:job:{job_id}:mem:{out_key}
-- ARGV[1]: expected_version (u64)
-- ARGV[2]: writer_task_id
-- ARGV[3]: updated_at_ms
-- ARGV[4]: token_count
-- ARGV[5]: tier ("L3" | "RAM")
-- ARGV[6]: payload

local current_ver = redis.call("HGET", KEYS[1], "version")
if not current_ver then
    current_ver = "0"
end

if tonumber(current_ver) ~= tonumber(ARGV[1]) then
    return { 0, tonumber(current_ver) } -- CAS CONFLICT
end

local next_ver = tonumber(current_ver) + 1
redis.call("HSET", KEYS[1],
    "version", next_ver,
    "writer_task_id", ARGV[2],
    "updated_at_ms", ARGV[3],
    "token_count", ARGV[4],
    "tier", ARGV[5],
    "payload", ARGV[6]
)

return { 1, next_ver } -- COMMIT OK
```

3. **Conflict Resolution:**
   * If the script returns `CAS CONFLICT`, another parallel task updated `out_key` while this task was executing.
   * The kernel discards the stale output, increments `attempt`, transitions the task to `RETRY_WAIT`, and re-assembles L1 with the newer `version` on the next run.

### 4.4 L3-to-RAM Paging Protocol

* **Page-Out (Eviction):** If `byte_size(payload) > 65536` (64 KB) or total L3 memory for `job_id` exceeds `JOB_L3_QUOTA_BYTES`, the kernel writes `payload` into PostgreSQL (`silicore_artifacts` table keyed by `(job_id, key, version)`), stores a compact pointer URI (`pg://artifacts/{job_id}/{key}/{version}`) in the Redis `payload` field, and sets `tier = "RAM"`.
* **Page-In:** When a downstream task declares that key in `memory_reads`, the L1 assembler inspects `tier`. If `tier == "RAM"`, it fetches the slice from PostgreSQL, enforces `MemorySliceRef.max_tokens` (via deterministic truncation or vector chunk selection using `pgvector`), and injects it into L1 without polluting L3.

---

## 5. Implementation Checklist (`v0.1` $\rightarrow$ `v0.2`)

- [x] Define Task DAG JSON Schema and validation invariants (`RFC-001 §2`).
- [x] Define Deterministic Scheduler State Machine and SMT I/O suspension semantics (`RFC-001 §3`).
- [x] Define Versioned L3 CAS Commit and L3-to-RAM paging protocol (`RFC-001 §4`).
- [x] Extract standalone JSON Schema to `schemas/task-dag.schema.json`.
- [x] Initialize Rust kernel daemon workspace (`silicore-kernel`, `silicore-dag`, `silicore-mem`, `silicore-mcp`).