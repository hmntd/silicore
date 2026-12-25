# Changelog

All notable changes to `silicore` are documented in this file.

## `v0.4.0` — Kernel Telemetry, Observability UI & Benchmark Suite (`2026-12-25`)

### Added
- **Non-blocking Telemetry Pipeline (`silicore-kernel`, `silicore-mem`):** Bounded `tokio::sync::mpsc` `TelemetryEmitter` writing strictly monotonic `seq_id` events across all 6 `RFC-004` categories (`JOB`, `SCHEDULER`, `CORE`, `MEMORY`, `MCP_BUS`, `SECURITY`) into `silicore:telemetry:events` (`MAXLEN ~ 10000`) and `silicore:job:{job_id}:events` (`86400s` TTL on terminal state), with W3C `trace_id`/`span_id` propagation and default PII/secret redaction.
- **SSE Fan-Out, PostgreSQL Archiver & Prometheus `/metrics`:** `GET /v1/telemetry/stream` (initial `event: snapshot` + monotonic `event: telemetry` deltas + `Last-Event-ID` resume), `archiver` Redis Streams consumer group persisting into `silicore_telemetry_events`, `GET /v1/jobs/{job_id}/events`, `GET /v1/jobs`, and `GET /metrics` exposing all 7 `RFC-004 §3.1` metrics (`silicore_routing_tokens_total == 0`).
- **OpenTelemetry GenAI OTLP Exporter (`otel.rs`):** Opt-in `otel` Redis Streams consumer group emitting parented `invoke_agent silicore.job`, `chat {model_id}`, `execute_tool {server}:{tool}`, and `silicore.mmu.*` spans with pinned schema URL, W3C `params._meta.traceparent` propagation over `stdio` + `SSE`, and optional Jaeger Compose profile (`--profile observability`).
- **Real-Time Vue 3 + PrimeVue 5 "Task Manager" UI (`web/`):** Pure-black dark-mode dashboard with `JetBrains Mono`, system-default theme persistence, Core Pool Grid, interactive DAG Execution Graph (`Drawer` inspector), Memory & MCP Bus Panel, and filterable Event Firehose.
- **Head-to-Head Benchmark Suite (`crates/silicore-bench`):** Dual-mode (`deterministic-mock` / `live-api`) harness comparing `silicore` (including one-shot planner tokens and latency) against a transparent Manager-LLM baseline across `B1`–`B4` with rubric Accuracy Parity Gate (`±2%`), `RFC-004 §4.5` JSON reports, Markdown scorecards, and `RFC-004 §4.4` threshold enforcement.
- **CI & Smoke Gate:** Added `scripts/smoke-test-v0.4.sh` and a dedicated `web` job (`npm ci`, `type-check`, `test`, `build`) in `.github/workflows/ci.yml`.
- **Docs:** Added `benchmarks/README.md`, `benchmarks/PUBLISHED_RESULTS.md`, and `docs/v0.4.0-acceptance-criteria.md`; updated `RFC-004` status to `Implemented`.

### Changed
- Bumped workspace version to `0.4.0` across all 5 crates (`silicore-dag`, `silicore-mem`, `silicore-mcp`, `silicore-kernel`, `silicore-bench`).
- Extended `PlannerOutput` with `prompt_tokens`, `cached_tokens`, and `completion_tokens` for exact end-to-end planner cost accounting.

## `v0.3.0` — MCP System Bus, Security Boundaries & `SUSPENDED_IO` (`2026-12-24`)
- Implemented `SILICORE_MCP_CONFIG` boot loader, `SecretResolver` (`env:`/`file:`), `stdio` & `SSE` MCP transports, 3-tier rate limiting & circuit breaker, `SUSPENDED_IO` fan-out/fan-in barrier with oversized response spilling, `silicore-llm-worker`, and `silicore-plan`.

## `v0.2.0` — Deterministic Scheduler Daemon (`2026-12-23`)
- Implemented priority run queue, heterogeneous core worker protocol, L1 MMU assembly, Redis L3 CAS coherence, PostgreSQL RAM paging, dead-core reaper, timeout sweeper, and `smoke-test-v0.2.sh`.

## `v0.1.0-rfc` — Architecture Specifications & JSON Schemas
- Published `RFC-001` through `RFC-004` and standalone Draft 2020-12 JSON Schemas under `schemas/`.
