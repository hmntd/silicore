# silicore `v0.2.0` Release Acceptance Criteria

This document is the canonical release-readiness checklist for **silicore v0.2.0 — Deterministic Scheduler Daemon**.

**Audit Rules:**
- Every sub-criterion (`AC-1.1` through `AC-7.4`) is marked `PASS` only when both the implementation **and** an automated test or live command output verify it.
- Reference specifications:
  - [RFC-001: Core Runtime Architecture](rfc-001-architecture.md)
  - [RFC-002: Core Worker Protocol](rfc-002-core-worker-protocol.md)
  - [task-dag.schema.json](../schemas/task-dag.schema.json)
  - [worker-result.schema.json](../schemas/worker-result.schema.json)

---

## Acceptance Criteria Matrix (`AC-1.1` through `AC-7.4`)

| AC ID | Requirement | Primary Files | Verification Test / Command | Status |
| :--- | :--- | :--- | :--- | :--- |
| **AC-1.1** | Root `Cargo.toml` sets `[workspace.package] version = "0.2.0"`; all 4 member crates inherit `version.workspace = true` with no stale `0.1.0` crate versions. | `Cargo.toml`, `crates/*/Cargo.toml` | `cargo metadata --no-deps --format-version 1` + grep check | PASS |
| **AC-1.2** | `GET /healthz` returns `"version": "0.2.0"` derived from `env!("CARGO_PKG_VERSION")`. | `crates/silicore-kernel/src/lib.rs` | `http_healthz_returns_200_with_version`, `smoke-test-v0.2.sh` | PASS |
| **AC-1.3** | Required files present (`docker-compose.yml`, `.env.example`, `infra/init.sql`, `silicore-mock-worker.rs`, executable `scripts/smoke-test-v0.2.sh`). | repo root, `infra/`, `scripts/` | `ls -la` | PASS |
| **AC-1.4** | `README.md` has `v0.2` Quickstart and checked `v0.2` roadmap item; `RFC-001` and `RFC-002` statuses reflect `v0.2` implementation without gratuitous spec version bumps. | `README.md`, `docs/rfc-001-architecture.md`, `docs/rfc-002-core-worker-protocol.md` | File inspection | PASS |
| **AC-2.1** | `docker compose up -d` starts `redis:7.4-alpine` (`--appendonly yes`) and `pgvector/pgvector:pg17`, both reporting `healthy`. | `docker-compose.yml` | `docker compose up -d && docker compose ps` | PASS |
| **AC-2.2** | `infra/init.sql` creates `silicore_jobs` and `silicore_artifacts` idempotently (`IF NOT EXISTS`) with `ON DELETE CASCADE` FK and composite PK `(job_id, artifact_key, version)`. | `infra/init.sql` | `psql \d silicore_jobs -c "\d silicore_artifacts"` | PASS |
| **AC-2.3** | `GET /healthz` runs live Redis `PING` and Postgres `SELECT 1`; returns `200 OK` when healthy or `503 Service Unavailable` with diagnostics if either fails. | `crates/silicore-kernel/src/lib.rs` | `e2e_diamond_dag_and_mcp_not_implemented`, `healthz_returns_503_when_backing_store_unreachable` | PASS |
| **AC-3.1** | `POST /v1/cores/register` enforces `RFC-002 §2.2` bounds (`422` on invalid, `201` on valid), populates pool/meta, sets `PX 6000` lease. | `crates/silicore-kernel/src/lib.rs`, `worker.rs` | `core_registration_validate_enforces_rfc002_bounds`, `core_lifecycle_registration_heartbeat_drain_deregister_and_next_polling` | PASS |
| **AC-3.2** | `POST /v1/cores/{worker_id}/heartbeat` refreshes `6000 ms` lease TTL, updates `drain_mode`/`avg_ttft_ms`/`upstream_error_rate_1m`, returns `404` for unknown cores; draining cores receive zero dispatches. | `crates/silicore-kernel/src/lib.rs`, `scheduler.rs` | `select_core_prefers_cache_affinity_load_ratio_and_excludes_draining`, `core_lifecycle_registration_heartbeat_drain_deregister_and_next_polling` | PASS |
| **AC-3.3** | `DELETE /v1/cores/{worker_id}` returns `409 Conflict` when `active_threads > 0` (unless `?force=true`), `204 No Content` once drained, cleaning up pool/meta/lease/affinity/inbox/running keys. | `crates/silicore-kernel/src/lib.rs` | `core_lifecycle_registration_heartbeat_drain_deregister_and_next_polling` | PASS |
| **AC-3.4** | `GET /v1/cores` returns workers grouped by `CapabilityClass` with `active_threads`, `max_concurrent_threads`, `drain_mode`, `model_id`, and `avg_ttft_ms`. | `crates/silicore-kernel/src/lib.rs` | `core_lifecycle_registration_heartbeat_drain_deregister_and_next_polling` | PASS |
| **AC-3.5** | Background reaper (`1000 ms`) evicts expired cores, reclaims `core:{id}:running` tasks, increments `attempt`, and schedules `RETRY_WAIT` with backoff or terminal `FAILED` + `CANCELLED` cascade. | `crates/silicore-kernel/src/scheduler.rs` | `dead_core_reaper_evicts_expired_worker_and_reschedules_task`, `l1_overflow_and_retry_exhausted_reaper_cascade` | PASS |
| **AC-4.1** | `POST /v1/jobs` validates DAG (`422` on invalid), persists `silicore_jobs`, seeds `initial_context` at `v1` (RAM if `> 65,536` bytes), stores nodes/deps, enqueues roots, returns `202 Accepted`. | `crates/silicore-kernel/src/lib.rs`, `silicore-mem/src/store.rs` | `dag_tests.rs`, `job_admission_initial_context_contract_enforcement_and_escalation` | PASS |
| **AC-4.2** | `runq_score` preserves exact `priority` order and millisecond FIFO tie-breaking inside IEEE-754 `f64` 53-bit significand precision. | `crates/silicore-kernel/src/scheduler.rs` | `runq_score_preserves_priority_and_fifo_precision` | PASS |
| **AC-4.3** | Dispatcher prefers non-draining leased cores with `job_id` in `affinity` (capped at 16), tie-breaking by lowest `active_threads / max_concurrent_threads`. | `crates/silicore-kernel/src/scheduler.rs` | `select_core_prefers_cache_affinity_load_ratio_and_excludes_draining` | PASS |
| **AC-4.4** | `GET /v1/jobs/{job_id}` reports `routing_tokens == 0`, `tokens_used`, `cost_usd`, node states/attempts, and committed artifact keys + versions. | `crates/silicore-kernel/src/lib.rs` | `e2e_diamond_dag_and_mcp_not_implemented`, `smoke-test-v0.2.sh` | PASS |
| **AC-5.1** | `GET /v1/cores/{worker_id}/next?timeout_ms=5000` caps wait at `10_000 ms`, returns `200 L1Frame` (ordered `memory_reads`, `read_versions`, `expected_write_versions`), `204` on timeout, `404` for unknown cores. | `crates/silicore-kernel/src/lib.rs` | `core_lifecycle_registration_heartbeat_drain_deregister_and_next_polling`, `e2e_diamond_dag_and_mcp_not_implemented` | PASS |
| **AC-5.2** | Oversized slices truncate 60/40 with exact `[SILICORE_MMU_TRUNCATED: omitted {N} tokens of key="{key}" v{version}]` marker; static overflow fails with `ERR_L1_OVERFLOW` and cascades `CANCELLED`. | `crates/silicore-mem/src/tier.rs`, `scheduler.rs` | `truncate_deterministic_preserves_60_40_with_exact_marker`, `l1_assembly_enforces_budget_truncation_and_required_slices`, `l1_overflow_and_retry_exhausted_reaper_cascade` | PASS |
| **AC-5.3** | `POST /v1/tasks/result` returns `409 Conflict` if task is not `RUNNING` for matching `worker_id` and `attempt`; `FINAL_OUTPUT` enforces exact `memory_writes` key match (`SCHEMA_VIOLATION`, no commit). | `crates/silicore-kernel/src/lib.rs` | `job_admission_initial_context_contract_enforcement_and_escalation` | PASS |
| **AC-5.4** | Artifact commits execute `CAS_COMMIT_LUA` against `expected_write_versions`; stale writes return conflict (`[0, actual_ver]`) and transition to `RETRY_WAIT` with zero silent overwrites. | `crates/silicore-mem/src/store.rs`, `keys.rs` | `l3_cas_conflict_detection_prevents_silent_overwrite` | PASS |
| **AC-5.5** | Payloads `> 65,536` bytes persist to Postgres `silicore_artifacts`, store `pg://artifacts/{job_id}/{key}/{version}` in Redis with `tier = "RAM"`, and page back into L1 transparently. | `crates/silicore-mem/src/store.rs` | `ram_page_out_and_page_in_over_64kb`, `job_admission_initial_context_contract_enforcement_and_escalation` | PASS |
| **AC-6.1** | Retryable errors enqueue into `silicore:retryq` with exponential backoff (`backoff_ms * 2^(attempt - 1)`), promoted by `250 ms` sweeper; `SchemaViolation`/`ModelRefusal` escalate capability at `attempt >= 2`. | `crates/silicore-kernel/src/scheduler.rs` | `capability_escalation_and_backoff_rules`, `job_admission_initial_context_contract_enforcement_and_escalation` | PASS |
| **AC-6.2** | Sweeper reclaims tasks exceeding `started_at_ms + task.timeout_ms` (`RETRY_WAIT` / `FAILED`) and aborts jobs exceeding `deadline_ms` (`CANCELLED` / Postgres `FAILED`). | `crates/silicore-kernel/src/scheduler.rs` | `sweeper_enforces_task_timeout_and_job_deadline` | PASS |
| **AC-6.3** | Turn cost uses cached vs. uncached `TokenUsage::cost_usd`; exceeding `max_tokens` or `max_cost_usd` aborts job (`FAILED` / `BUDGET_EXCEEDED`), cancels tasks, syncs Postgres, returns `JOB_BUDGET_ABORTED`. | `crates/silicore-kernel/src/worker.rs`, `lib.rs` | `token_usage_cost_usd_accounts_for_cached_tokens`, `budget_gate_aborts_job_and_cancels_remaining_nodes` | PASS |
| **AC-6.4** | Submitting `WorkerOutcome::McpToolCall` returns `501 Not Implemented` cleanly without crashing, leaking core slots, or corrupting job state. | `crates/silicore-kernel/src/lib.rs` | `e2e_diamond_dag_and_mcp_not_implemented` | PASS |
| **AC-7.1** | `cargo metadata --no-deps --format-version 1` confirms all 4 workspace packages are at version `0.2.0`. | `Cargo.toml` | Metadata check command | PASS |
| **AC-7.2** | `docker compose up -d`, `docker compose ps`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` all exit `0` (including v0.1 schema conformance tests). | Workspace | Full verification command suite | PASS |
| **AC-7.3** | `./scripts/smoke-test-v0.2.sh` exits `0`, prints `SMOKE TEST PASSED!`, and cleanly stops mock workers and kernel without warnings. | `scripts/smoke-test-v0.2.sh` | `./scripts/smoke-test-v0.2.sh` | PASS |
| **AC-7.4** | PostgreSQL `silicore_jobs` persists completed jobs with accurate `status`, `tokens_used`, and `cost_usd`. | `infra/init.sql`, `scheduler.rs` | `docker compose exec -T postgres psql ...` | PASS |

---

## Verification Command Suite

```bash
# AC-7.1: Workspace package version alignment
cargo metadata --no-deps --format-version 1 \
  | python3 -c "import sys, json; pkgs = json.load(sys.stdin)['packages']; print([(p['name'], p['version']) for p in pkgs]); assert all(p['version'] == '0.2.0' for p in pkgs)"

# AC-7.2: Backing stores, formatting, lint, and full unit + integration test suite
docker compose up -d
docker compose ps
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# AC-7.3: End-to-end diamond DAG smoke test with heterogeneous mock workers
./scripts/smoke-test-v0.2.sh

# AC-7.4: PostgreSQL persistence verification
docker compose exec -T postgres psql -U silicore -d silicore \
  -c "SELECT job_id, status, tokens_used, cost_usd FROM silicore_jobs ORDER BY created_at DESC LIMIT 5;"
```

---

## Latest Verified Audit Result (`2026-12-23`)

- **Verdict:** `READY FOR v0.2.0 TAG` — **29 `PASS` / 0 `PARTIAL` / 0 `FAIL`**
- **Test Suite:** `40 passed, 0 failed` (`silicore-dag`: 10, `silicore-mcp`: 5, `silicore-mem`: 6, `silicore-kernel` unit/schema: 9, `v02_integration`: 10)
- **Lint & Format:** `cargo fmt --all -- --check` (exit `0`), `cargo clippy --workspace --all-targets -- -D warnings` (exit `0`, 0 warnings)
- **Smoke Test:** `./scripts/smoke-test-v0.2.sh` exited `0` (`SMOKE TEST PASSED!`, `job_id=d2da3e73-85e5-4a30-bb96-4500b4d1790b`, `status: "COMPLETED"`, `routing_tokens: 0`, `tokens_used: 780`, `cost_usd: 0.00153765`, clean worker + kernel shutdown with zero warnings)
- **Backing Stores:** Active `desktop-linux` Docker Compose stack healthy (`silicore-redis-1`, `silicore-postgres-1`)
- **Environment Note:** `CARGO_TARGET_DIR=/tmp/silicore-target` was used for builds/tests because the root partition has limited free disk space (~3.9 GB).
