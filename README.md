# silicore

[![CI](https://github.com/hmntd/silicore/actions/workflows/ci.yml/badge.svg)](https://github.com/hmntd/silicore/actions/workflows/ci.yml)

**A deterministic, OS-style runtime for AI agents: heterogeneous model cores, tiered context memory, and MCP as the system bus.**

> Stop using a $15/M-token reasoning model as a glorified task scheduler.

---

## The Problem

Most modern AI agent frameworks rely on a **Manager-LLM pattern**: one large, expensive model plans the work, spawns sub-agents, routes messages, and merges results. At scale, this breaks down:

* **Routing Overhead:** Every scheduling decision burns tokens and adds seconds of latency.
* **Context Bloat:** Passing full conversation histories between agents degrades reasoning quality and explodes costs.
* **Head-of-Line Blocking:** A single slow tool call stalls the entire workflow instead of yielding execution to other ready tasks.
* **Race Conditions:** Parallel sub-agents frequently overwrite shared state with no coherence guarantees.

## The Solution: Hardware-Inspired Orchestration

`silicore` separates **control** from **cognition**. Inspired by modern multi-core CPU architectures and OS kernels, it replaces the "manager LLM" with a lightweight, deterministic scheduler that manages heterogeneous LLM workers ("cores") and external MCP tools ("peripherals").

### Architecture

```mermaid
flowchart TD
    User([Incoming Goal / Job]) --> Decomposer[One-Shot DAG Planner]
    Decomposer --> RunQueue[(OS Run Queue / Priority Streams)]

    subgraph Kernel [Deterministic Kernel Daemon]
        RunQueue --> Scheduler{OS Scheduler<br/>Zero-Token Routing}
        Scheduler -->|High Complexity| Core1
        Scheduler -->|Fast / Routine| Core2
        Scheduler -->|Tool / I/O| Core3
    end

    subgraph Cores [Heterogeneous Model Cores]
        Core1[Core 1: Heavy Reasoning Model<br/>L1 Private Context]
        Core2[Core 2: Fast/Cheap Model<br/>L1 Private Context]
        Core3[Core 3: Local / Specialized Model<br/>L1 Private Context]
    end

    subgraph Memory [Tiered Memory & Coherence]
        L3[(L3 Shared Cache<br/>Redis Versioned State)]
        RAM[(Main Memory / RAM<br/>PostgreSQL + pgvector)]
    end

    subgraph Bus [System / I/O Bus — MCP]
        MCP1[MCP: Filesystem]
        MCP2[MCP: Database / API]
        MCP3[MCP: Web / Search]
    end

    Core1 <-->|Read/Write Slice| L3
    Core2 <-->|Read/Write Slice| L3
    Core3 <-->|Read/Write Slice| L3
    L3 <-->|Page In / Out| RAM

    Core1 -.->|Async I/O Suspend| Bus
    Core2 -.->|Async I/O Suspend| Bus
    Core3 -.->|Async I/O Suspend| Bus
```

### Hardware-to-AI Mapping

| CPU / OS Concept | `silicore` Equivalent | Role in the Runtime |
| :--- | :--- | :--- |
| **OS Scheduler** | **Deterministic Control Plane** | Routes tasks in milliseconds with zero token cost; enforces priority, retries, and fairness. |
| **CPU Cores** | **Heterogeneous AI Agents** | Like ARM `big.LITTLE`: routes trivial tasks to fast/cheap models and hard tasks to reasoning models. |
| **Threads (SMT)** | **Concurrent Sub-tasks** | When a sub-task stalls waiting on an MCP tool call, the core immediately executes another ready task. |
| **L1 / L2 Cache** | **Agent Context Window** | Fast, private, strictly size-limited working memory containing only the exact slice needed for the active step. |
| **L3 Cache / RAM** | **Shared State Store** | Versioned key-value and vector memory so parallel agents never corrupt or overwrite each other's artifacts. |
| **System / I/O Bus** | **MCP Servers** | Standardized peripheral bus with kernel-level rate limiting, timeouts, and permission boundaries. |

---

## Core Design Principles

1. **Zero-Token Scheduling:** An LLM is used *once* to decompose an ambiguous goal into a structured task DAG. Every dispatch, retry, and fallback after that is 100% deterministic code.
2. **Strict Context Isolation:** Agents never inherit raw parent chat histories. They read versioned state slices from L3 and write structured outputs back.
3. **Non-Blocking I/O:** Slow MCP tool calls suspend the active thread and free the worker core for other queued tasks.
4. **Optimistic State Coherence:** Every shared artifact carries a version number, preventing parallel agents from silently clobbering each other's work.

---

## Target Stack

| Layer | Technology | Responsibility |
| :--- | :--- | :--- |
| **Kernel & Scheduler** | **Rust** (`tokio`, `axum`) | Low-overhead async daemon with deterministic task dispatch and I/O suspension. |
| **Run Queue & L3 Cache** | **Redis** (Streams + Hashes) | Sub-millisecond priority queuing and optimistic versioned state (`WATCH` / version keys). |
| **Main Memory (RAM)** | **PostgreSQL** (`pgvector`) | Durable task DAG persistence, artifact storage, and semantic memory paging. |
| **Peripheral Bus** | **MCP** (JSON-RPC) | Standardized tool execution layer with centralized rate limits, timeouts, and permissions. |
| **Observability UI** | **Vue 3 + TypeScript** | Real-time "Task Manager" showing active model cores, stalled threads, and L1/L3 cache hit rates. |

---

## Specifications

| Spec | Title | Standalone JSON Schema |
| :--- | :--- | :--- |
| [RFC-001](docs/rfc-001-architecture.md) | Core Runtime Architecture, Scheduler & Versioned L3 Memory | [task-dag.schema.json](schemas/task-dag.schema.json) |
| [RFC-002](docs/rfc-002-core-worker-protocol.md) | Core Worker Protocol, L1 Assembly & Output Contracts | [worker-result.schema.json](schemas/worker-result.schema.json) |
| [RFC-003](docs/rfc-003-mcp-bus-and-security.md) | MCP System Bus, Security Boundaries & `SUSPENDED_IO` Protocol | [mcp-bus-config.schema.json](schemas/mcp-bus-config.schema.json) |
| [RFC-004](docs/rfc-004-telemetry-and-benchmarks.md) | Kernel Telemetry Stream, Observability & Benchmark Suite | [telemetry-event.schema.json](schemas/telemetry-event.schema.json) |
| [v0.2 Criteria](docs/release-criteria-v0.2.md) | Release Acceptance Criteria & Verification Matrix (`AC-1.1`–`AC-7.4`) | — |
| [v0.3 Criteria](docs/v0.3.0-acceptance-criteria.md) | MCP Bus, `SUSPENDED_IO` & Live Worker Acceptance Criteria (`AC-1`–`AC-8`) | — |
| [v0.4 Criteria](docs/v0.4.0-acceptance-criteria.md) | Telemetry, Observability UI & Benchmark Acceptance Criteria (`AC-1`–`AC-8`) | — |

---

## Quickstart (`v0.2`)

Start the local Redis and PostgreSQL (`pgvector`) backing stores, run the kernel daemon, and execute the end-to-end diamond DAG smoke test:

```bash
# 1. Start Redis 7.4, PostgreSQL 17 (with pgvector + schema init), and the web UI (http://localhost:5173)
docker compose up -d

# 2. Run the deterministic scheduler daemon (reads REDIS_URL / DATABASE_URL / SILICORE_BIND_ADDR)
cargo run --bin silicore-kernel

# 3. Or run the end-to-end smoke tests
./scripts/smoke-test-v0.2.sh
./scripts/smoke-test-v0.3.sh
```

### Running Live Models + MCP (`v0.3`)

Attach any MCP peripheral manifest via `SILICORE_MCP_CONFIG`, start one or more OpenAI-compatible worker cores (`OpenAI`, `OpenRouter`, `vLLM`, or local `Ollama`), and compile goals into validated DAGs with `silicore-plan`:

```bash
# 1. Start the kernel with an MCP peripheral manifest
SILICORE_MCP_CONFIG=config/silicore.mcp.example.json cargo run --bin silicore-kernel

# 2. Attach worker cores (OpenAI example; omit OPENAI_API_KEY for local Ollama/vLLM)
OPENAI_BASE_URL=https://api.openai.com/v1 OPENAI_API_KEY=sk-... \
  cargo run --bin silicore-llm-worker -- \
    --capability fast_extract --model-id gpt-4.1-mini --threads 4 \
    --input-usd-per-1m 0.40 --cached-input-usd-per-1m 0.10 --output-usd-per-1m 1.60

# Local Ollama example (no API key needed)
OPENAI_BASE_URL=http://127.0.0.1:11434/v1 \
  cargo run --bin silicore-llm-worker -- \
    --capability reasoning --model-id qwen2.5:14b --threads 1 --strict-json-schema

# 3. Compile a goal once into a validated DAG, submit, and wait for completion
cargo run --bin silicore-plan -- \
  --model-id gpt-4.1-mini \
  --goal "Inspect the mock MCP echo tool and summarize its response" \
  --wait
```

### Observability UI (`web/`)

`docker compose up -d` builds and serves the Vue 3 + TypeScript + PrimeVue 5 "Task Manager" UI automatically at `http://localhost:5173` (override with `SILICORE_WEB_PORT` / `VITE_KERNEL_URL`). It connects to `GET /v1/telemetry/stream`, `GET /metrics`, `GET /v1/jobs`, and `GET /v1/cores`.

For hot-reload frontend development:

```bash
cd web
npm ci
npm run dev      # Vite dev server at http://localhost:5173
# Or verify types, tests, and production build:
npm run type-check && npm test && npm run build
```

### Running Benchmarks (`silicore-bench`)

`silicore-bench` compares `silicore` (including one-shot planner tokens and latency) against a transparent Manager-LLM baseline across `B1`–`B4` (`RFC-004 §4`):

```bash
# Deterministic CI regression mode (end-to-end with live kernel, Redis, Postgres & SSE checks)
./scripts/smoke-test-v0.4.sh

# Direct invocation against a running kernel
cargo run -p silicore-bench -- --mode deterministic-mock --trials 3 --workloads B1,B2,B3,B4 --assert-thresholds true
```

See [`benchmarks/README.md`](benchmarks/README.md) for `live-api` commands and [`benchmarks/PUBLISHED_RESULTS.md`](benchmarks/PUBLISHED_RESULTS.md) for the verified scorecard.

---

## Roadmap

- [x] **v0.1 — RFC & Architecture Spec:** Finalize task DAG schema, memory coherence protocol, and scheduler state machine.
- [x] **v0.2 — Deterministic Scheduler Daemon:** Priority run queue with heterogeneous model routing (fast core + reasoning core) and zero-token dispatch.
- [x] **v0.3 — Tiered Memory & MCP Bus:** Versioned L3 shared state in Redis, PostgreSQL paging, async MCP peripheral execution (`stdio` + `SSE`) with `SUSPENDED_IO` thread suspension, live OpenAI-compatible workers, and one-shot DAG planner CLI.
- [x] **v0.4 — Benchmarks & Live Demo:** Non-blocking Redis Streams/SSE telemetry, PostgreSQL archiver, Prometheus `/metrics`, opt-in OpenTelemetry GenAI OTLP export, real-time Vue 3 + PrimeVue "Task Manager" UI, and `silicore-bench` (`B1`–`B4`) head-to-head benchmark suite.

---

## Contributing

This project is in active development (`v0.4`). Open an issue to discuss the scheduler protocol, memory coherence design, MCP bus specification, or benchmark suite.

## License

Licensed under the [MIT License](LICENSE) — Copyright (c) 2026 Ruslan Bazavluk.