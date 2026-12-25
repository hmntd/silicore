# RFC-004: Kernel Telemetry Stream, Observability & Benchmark Suite

* **Status:** Implemented
* **Version:** `0.1.0`
* **Target Milestone:** `v0.1 — RFC & Architecture Spec` (Implemented in `v0.4`)
* **Depends On:** `RFC-001 (Core Runtime Architecture)`, `RFC-002 (Core Worker Protocol)`, `RFC-003 (MCP System Bus & Security)`
* **Core Components:** Kernel Telemetry Event Stream (Redis Streams + SSE), OpenTelemetry GenAI Mapping, Task Manager UI Data Contracts, Head-to-Head Benchmark Suite

---

## 1. Abstract

An OS-style runtime is only credible when its internal behavior is observable in real time and its performance claims are verifiable under controlled load. Without kernel-grade telemetry, operators cannot inspect why a task stalled, whether heterogeneous model pools are balanced, or how often L3 CAS conflicts trigger retries. Without reproducible head-to-head benchmarks, "zero-token deterministic scheduling" remains an unverified architectural claim.

This RFC specifies:
1. A low-overhead **Kernel Telemetry Event Stream** powering both a real-time "Task Manager" UI and external OpenTelemetry backends.
2. Derived systems metrics for core utilization, SMT I/O hiding efficiency, cache hit ratios, and budget burn.
3. A **Head-to-Head Benchmark Suite** comparing `silicore` against a standard Manager-LLM baseline across latency, token efficiency, cost, fault recovery, and output accuracy parity.

---

## 2. Kernel Telemetry Architecture & Event Stream

Every state mutation inside the kernel—scheduler dispatch, L1 assembly, L3 CAS commits, RAM paging, MCP bus calls, circuit-breaker trips, and budget updates—emits a structured, immutable `KernelTelemetryEvent`.

Telemetry emission is strictly **non-blocking**: the kernel appends events via pipelined Redis `XADD` into bounded streams so observability backpressure can never stall scheduling or inference.

### 2.1 Telemetry Pipeline

```mermaid
flowchart LR
    subgraph Kernel [Silicore Kernel Daemon]
        Sched[Scheduler & State Machine]
        MMU[L1 MMU / L3 CAS]
        Bus[MCP System Bus]
    end

    Sched -->|Non-blocking emit| Stream[(Redis Streams<br/>silicore:telemetry:events<br/>MAXLEN ~ 10000)]
    MMU -->|Non-blocking emit| Stream
    Bus -->|Non-blocking emit| Stream

    Stream -->|SSE Fan-Out<br/>GET /v1/telemetry/stream| UI[Observability UI<br/>Real-Time Task Manager]
    Stream -->|Consumer Group: archiver| PG[(PostgreSQL<br/>Run & Trace Archive)]
    Stream -->|Consumer Group: otel| OTel[OTLP Exporter<br/>OpenTelemetry GenAI]
```

### 2.2 Redis Keyspace & Retention

```text
silicore:telemetry:events              -> Redis Stream (global firehose, MAXLEN ~ 10000)
silicore:job:{job_id}:events           -> Redis Stream (per-job audit trail, EXPIRE 86400s after terminal job state)
silicore:telemetry:seq                 -> Monotonic integer sequence counter for deterministic UI ordering
```

### 2.3 Canonical Event Envelope

Every event emitted to Redis Streams and forwarded over SSE conforms to this base envelope:

```json
{
  "event_id": "019b4d80-2a1c-7000-8000-000000000109",
  "seq_id": 4821,
  "timestamp_ms": 1798029142310,
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "parent_span_id": "b7ad6b7169203331",
  "job_id": "019b4a10-7c2e-7000-8000-000000000001",
  "task_id": "query_advisories",
  "worker_id": "019b4b20-1a4f-7000-8000-000000000042",
  "category": "SCHEDULER",
  "event_type": "TASK_STATE_CHANGED",
  "severity": "INFO",
  "payload": {
    "from_state": "RUNNING",
    "to_state": "SUSPENDED_IO",
    "capability": "fast_extract",
    "attempt": 1,
    "reason": "mcp_tool_call_fanout",
    "pending_call_count": 2
  }
}
```

### 2.4 Event Taxonomy

| Category | Event Types | Required `payload` Fields |
| :--- | :--- | :--- |
| `JOB` | `JOB_ADMITTED`, `JOB_COMPLETED`, `JOB_FAILED`, `JOB_BUDGET_ABORTED` | `node_count`, `tokens_used`, `cost_usd`, `wall_time_ms`, `abort_reason` |
| `SCHEDULER` | `TASK_STATE_CHANGED`, `TASK_DISPATCHED`, `TASK_ESCALATED` | `from_state`, `to_state`, `capability`, `escalated_to`, `queue_wait_ms`, `affinity_hit` |
| `CORE` | `CORE_REGISTERED`, `CORE_HEARTBEAT_SUMMARY`, `CORE_DRAINING`, `CORE_EVICTED` | `capability`, `model_id`, `active_threads`, `max_threads`, `avg_ttft_ms`, `orphaned_tasks` |
| `MEMORY` | `L1_ASSEMBLED`, `L3_CAS_COMMITTED`, `L3_CAS_CONFLICT`, `RAM_PAGED_OUT`, `RAM_PAGED_IN` | `key`, `expected_version`, `actual_version`, `token_count`, `truncated_tokens`, `tier` |
| `MCP_BUS` | `MCP_CALL_STARTED`, `MCP_CALL_COMPLETED`, `MCP_RATE_LIMITED`, `MCP_CIRCUIT_TRANSITION`, `MCP_RESPONSE_SPILLED` | `server_id`, `tool`, `call_id`, `latency_ms`, `wait_ms`, `circuit_state`, `spill_key` |
| `SECURITY` | `MCP_PERMISSION_DENIED`, `MCP_SCHEMA_REJECTED`, `BUDGET_THRESHOLD_WARNING` | `server_id`, `tool`, `violation_code`, `budget_pct` |

### 2.5 Task Manager UI Stream Protocol (`GET /v1/telemetry/stream`)

To ensure the real-time observability UI renders accurate state even when opened mid-job or after a transient disconnect:

1. **Initial Snapshot Frame:** Upon SSE connect (optionally filtered by `?job_id={uuid}`), the kernel emits a single `event: snapshot` frame containing:
   * Active core pools (`active_threads / max_threads`, `model_id`, `drain_mode`, `avg_ttft_ms`).
   * Current DAG topology and per-node state for active jobs.
   * Run-queue depths per `CapabilityClass` and MCP peripheral circuit states.
   * `snapshot_seq_id`: the exact `seq_id` watermark of the snapshot.
2. **Monotonic Delta Frames:** Following the snapshot, the kernel streams `event: telemetry` frames whose `seq_id > snapshot_seq_id`, supporting standard `Last-Event-ID` reconnection from the Redis stream.
3. **PII & Secret Redaction Default:** Telemetry payloads MUST NEVER include raw prompt bodies, L3 artifact contents, MCP tool arguments containing secrets, or external auth headers. Opt-in content inspection requires explicit `SILICORE_TELEMETRY_CAPTURE_CONTENT=true` in non-production environments.

---

## 3. Derived Kernel Metrics & OpenTelemetry Mapping

### 3.1 Core Systems Metrics

The kernel exposes Prometheus-compatible metrics on `GET /metrics` and computes live rollups for the Task Manager UI:

| Metric Name | Formula / Definition | What It Proves |
| :--- | :--- | :--- |
| `silicore_sched_overhead_ratio` | $\frac{\sum t_{\text{dispatch}} + \sum t_{\text{l1\_assemble}} + \sum t_{\text{cas}}}{\sum t_{\text{wall\_job}}}$ | Quantifies deterministic kernel overhead (target: $< 2\%$ of wall time). |
| `silicore_core_utilization_ratio` | $\frac{\text{active\_threads}}{\text{max\_concurrent\_threads}}$ per capability pool | Shows whether `big.LITTLE` model pools are saturated or under-provisioned. |
| `silicore_smt_io_hiding_ratio` | $\frac{\sum t_{\text{core\_busy\_during\_suspended\_io}}}{\sum t_{\text{suspended\_io}}}$ | Measures how effectively cores execute other ready tasks while peers wait on MCP I/O. |
| `silicore_prompt_cache_hit_ratio` | $\frac{\sum \text{cached\_tokens}}{\sum \text{prompt\_tokens}}$ | Validates job-affinity routing (`RFC-002 §2.3`) for provider prompt prefix caching. |
| `silicore_l3_hit_ratio` | $\frac{\text{l3\_reads}}{\text{l3\_reads} + \text{ram\_page\_ins}}$ | Tracks L3 working-set efficiency vs. PostgreSQL RAM paging frequency. |
| `silicore_cas_conflict_rate` | $\frac{\text{l3\_cas\_conflicts}}{\text{l3\_cas\_attempts}}$ | Flags hot shared keys causing optimistic concurrency retries. |
| `silicore_routing_tokens_total` | Cumulative tokens spent on scheduling after initial DAG compilation | Must remain strictly `0` during execution (vs. Manager-LLM routing overhead). |

### 3.2 OpenTelemetry GenAI Export Mapping

To stay compatible with standard observability stacks (Jaeger, Grafana Tempo, Honeycomb, Datadog), the async OTLP exporter maps `silicore` runtime spans to the OpenTelemetry GenAI semantic conventions (`open-telemetry/semantic-conventions-genai`):

| `silicore` Operation | OTel Span Name & Kind | Standard & Custom Attributes |
| :--- | :--- | :--- |
| Top-level DAG Job | `invoke_agent silicore.job` (`SERVER`) | `gen_ai.operation.name="invoke_agent"`, `gen_ai.agent.id=job_id`, `silicore.dag.nodes` |
| Worker Core Inference | `chat {model_id}` (`CLIENT`) | `gen_ai.operation.name="chat"`, `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `silicore.core.capability`, `silicore.l1.truncated_tokens` |
| MCP Peripheral Call | `execute_tool {server}:{tool}` (`CLIENT`) | `gen_ai.operation.name="execute_tool"`, `gen_ai.tool.name`, `gen_ai.tool.call.id`, `silicore.mcp.server`, `silicore.mcp.rate_limit_wait_ms` |
| L1 Assembly / L3 CAS | `silicore.mmu.{op}` (`INTERNAL`) | `silicore.mem.key`, `silicore.mem.version`, `silicore.mem.tier`, `silicore.cas.result` |

> **Note on Stability:** OpenTelemetry GenAI semantic conventions remain in `Development` stability. The exporter pins its emitted schema URL in configuration (`SILICORE_OTEL_GENAI_SCHEMA_VERSION`) and keeps `gen_ai.input.messages` / `gen_ai.output.messages` disabled by default to prevent secret leakage.

---

## 4. Head-to-Head Benchmark Suite (`v0.4`)

To demonstrate measurable engineering value over existing orchestrators, `v0.4` ships a reproducible CLI harness (`silicore-bench`) comparing `silicore` against a **Manager-LLM Baseline**.

### 4.1 Experimental Controls & Fairness Invariants

A benchmark is only trustworthy if the baseline is not a strawman. Both systems MUST obey five strict invariants:

1. **Identical Underlying Models:** Both systems call the exact same LLM providers and model versions. The baseline uses the flagship `reasoning` model as its manager and may delegate to the same worker models if its framework supports it.
2. **Identical MCP Peripherals:** Both systems invoke the exact same MCP server binaries and test datasets.
3. **Dual Execution Modes:**
   * **`deterministic-mock` mode (CI / Regression):** Mock LLM and MCP servers emit fixed token counts, realistic latency distributions (e.g., TTFT + per-token streaming delay, configurable MCP I/O latency), and deterministic structured outputs so PR regressions are measurable with near-zero noise.
   * **`live-api` mode (Published Benchmarks):** Real provider APIs and real MCP servers run across $N \ge 10$ trials per workload to capture genuine tail latency (`p50`, `p95`, `p99`), rate-limit jitter, and real output quality.
4. **End-to-End Accounting:** `silicore` measurements MUST include the initial **One-Shot DAG Planner** tokens and latency in its totals—never excluded from the scorecard.
5. **Accuracy Parity Gate:** Every workload includes an automated rubric (deterministic schema/assertion verifier plus fixed rubric checks). Speed or cost wins are **disqualified** if `silicore` scores lower on task correctness than the Manager-LLM baseline.

### 4.2 Baseline Definition (`manager-llm-baseline`)

The reference baseline represents the standard industry pattern:
* A single flagship reasoning model acts as Manager: receives the goal, decides which sub-agent or tool to invoke next, passes accumulated conversation context, awaits tool/sub-agent completion, and synthesizes the final response.
* Implemented transparently in `benchmarks/baselines/` (minimal loop + optional adapter for a mainstream graph/manager library) so third parties can inspect and verify there is no artificial slowdown.

### 4.3 Canonical Benchmark Workloads

| ID | Workload Name | DAG / Task Shape | Architectural Bottleneck Tested |
| :--- | :--- | :--- | :--- |
| **`B1`** | **Wide Fan-Out / Fan-In Audit** | 12 independent repository/document inspection nodes feeding 2 intermediate aggregators and 1 final synthesis node (15 nodes total). | **Context Bloat & Routing Overhead:** Manager-LLM re-reads growing conversation history on every delegation step; `silicore` dispatches all 12 leaves in parallel with strict L1 slicing. |
| **`B2`** | **High-Latency MCP I/O Stress** | 8 tasks invoking slow MCP peripherals (`2000 ms`–`8000 ms` simulated response delay) mixed with 8 fast extraction tasks on a fixed pool of 4 core slots. | **SMT Thread Suspension:** Blocking orchestrators suffer head-of-line blocking on the 4 slots; `silicore` transitions stalled tasks to `SUSPENDED_IO` and keeps cores saturated. |
| **`B3`** | **Heterogeneous `big.LITTLE` Routing** | 20-node pipeline where 16 nodes are routine extraction/classification (`fast_extract`) and 4 nodes require deep synthesis (`reasoning`). | **Cost Efficiency:** Compares deterministic capability routing across cheap + heavy pools against a flagship-heavy Manager-LLM loop. |
| **`B4`** | **Contention & Chaos Injection** | 6 parallel branches writing to overlapping L3 artifact keys while a fault proxy injects 10% transient MCP timeouts and kills 1 active worker core mid-run. | **Coherence & Fault Recovery:** Verifies `0` silent state overwrites (via CAS conflict retries), sub-10s dead-core task reclamation, and capability escalation recovery. |

### 4.4 Acceptance Thresholds (`v0.4` Release Criteria)

For `v0.4` to be tagged release-ready, `silicore` must meet or exceed these targets in `live-api` mode ($N = 10$ runs per workload):

| Metric | Target vs. Manager-LLM Baseline | Primary Workload |
| :--- | :--- | :--- |
| **End-to-End Wall-Clock Latency (p50)** | $\ge 2.0\times$ faster | `B1`, `B2` |
| **Total Token Consumption (incl. Planner)** | $\ge 40\%$ reduction | `B1`, `B3` |
| **Total Inference Cost (USD)** | $\ge 50\%$ reduction | `B3` |
| **Post-Plan Orchestration Routing Tokens** | Strictly `0` | All (`B1`–`B4`) |
| **Core Utilization Under I/O Stalls** | $\ge 75\%$ active compute while peers are in `SUSPENDED_IO` | `B2` |
| **Silent State Overwrites Under Contention** | Strictly `0` (100% CAS detection) | `B4` |
| **Output Correctness / Accuracy Parity** | $\ge 100\%$ of baseline rubric score ($\pm 2\%$ tolerance) | All (`B1`–`B4`) |

### 4.5 Benchmark Artifact Report Format (`benchmarks/results/{run_id}.json`)

Every benchmark run emits a self-contained JSON report that can be committed or rendered into markdown comparison tables:

```json
{
  "run_id": "019b5010-9c44-7000-8000-000000000007",
  "silicore_commit": "a1b2c3d",
  "mode": "live-api",
  "trials_per_workload": 10,
  "hardware_profile": {
    "os": "Ubuntu 26.04",
    "kernel_cores": 8,
    "redis_version": "7.4",
    "postgres_version": "17"
  },
  "workloads": [
    {
      "workload_id": "B1",
      "silicore": {
        "wall_time_ms": { "p50": 11420, "p95": 13890, "p99": 14600 },
        "planner_tokens_mean": 1120,
        "routing_tokens_mean": 0,
        "total_tokens_mean": 28450,
        "cost_usd_mean": 0.062,
        "prompt_cache_hit_ratio": 0.41,
        "cas_conflicts_total": 0,
        "rubric_accuracy": 0.96
      },
      "baseline": {
        "wall_time_ms": { "p50": 34810, "p95": 42100, "p99": 45900 },
        "routing_tokens_mean": 19400,
        "total_tokens_mean": 67200,
        "cost_usd_mean": 0.241,
        "rubric_accuracy": 0.95
      },
      "delta": {
        "speedup_p50": 3.05,
        "token_reduction_pct": 57.66,
        "cost_reduction_pct": 74.27,
        "accuracy_parity_passed": true
      }
    }
  ]
}
```

---

## 5. Implementation Checklist (`v0.1` $\rightarrow$ `v0.4`)

- [x] Define non-blocking Redis Streams + SSE telemetry pipeline and snapshot/delta UI protocol (`RFC-004 §2`).
- [x] Define derived kernel metrics and OpenTelemetry GenAI semantic convention mapping (`RFC-004 §3`).
- [x] Define fair-comparison invariants, Manager-LLM baseline, 4 canonical workloads (`B1`–`B4`), and release thresholds (`RFC-004 §4`).
- [x] Extract `schemas/telemetry-event.schema.json` to complete the `v0.1` schema suite.
- [x] Tag `v0.1.0-rfc` and scaffold the Rust workspace for `v0.2` (`silicore-kernel`, `silicore-dag`, `silicore-mem`, `silicore-mcp`).