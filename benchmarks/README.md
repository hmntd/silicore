# Silicore Benchmark Suite (`silicore-bench`)

Implements the head-to-head benchmark suite specified in [`docs/rfc-004-telemetry-and-benchmarks.md`](../docs/rfc-004-telemetry-and-benchmarks.md) (§4), comparing **`silicore`** against a transparent **Manager-LLM Baseline**.

## Fairness Invariants (`RFC-004 §4.1`)

1. **Identical Models & Pricing:** Both `silicore` and `manager-llm-baseline` invoke the exact same reasoning model, endpoint, and pricing table.
2. **Identical MCP Peripherals:** Both systems call the exact same `silicore-mock-mcp` (or configured live MCP) server binaries.
3. **Dual Execution Modes:**
   - `deterministic-mock`: In-process OpenAI-compatible mock server with payload-derived token accounting, prefix-cache simulation, and deterministic TTFT + per-token latency profiles for noise-free CI regression checks.
   - `live-api`: Real OpenAI-compatible endpoints run over `N >= 10` trials per workload to capture real tail latency (`p50`, `p95`, `p99`), jitter, and model accuracy.
4. **End-to-End Planner Accounting:** Every `silicore` measurement includes the one-shot DAG planner's tokens, cost USD, and compilation latency.
5. **Accuracy Parity Gate (`±2%`):** Every workload runs a deterministic rubric verifier (`src/rubric.rs`); speed or cost wins fail if `silicore.rubric_accuracy + 0.02 < baseline.rubric_accuracy`.

## Canonical Workloads (`RFC-004 §4.3`)

| ID | Name | Shape | Primary Bottleneck |
| :--- | :--- | :--- | :--- |
| **`B1`** | Wide Fan-Out / Fan-In Audit | 12 leaf audits → 2 aggregators → 1 synthesis (15 nodes) | Context bloat & routing overhead |
| **`B2`** | High-Latency MCP I/O Stress | 8 slow MCP calls (`2000–2350 ms`) + 8 compute tasks (`950 ms`) on fixed 4-slot pool | SMT `SUSPENDED_IO` thread suspension |
| **`B3`** | Heterogeneous `big.LITTLE` Routing | 16 `fast_extract` + 4 `reasoning` nodes (20 nodes) | Cost & token efficiency |
| **`B4`** | Contention & Chaos Injection | 6 parallel branches on overlapping `shared.audit_ledger`, transient timeout + mid-run core kill | L3 CAS coherence & dead-core recovery |

## Running

### Deterministic Mock Mode (CI / Local Regression)

```bash
# Start Redis & Postgres, launch silicore-kernel with bench_mcp, and run smoke-test-v0.4.sh:
./scripts/smoke-test-v0.4.sh

# Or run directly against a running kernel:
cargo run -p silicore-bench -- \
  --mode deterministic-mock \
  --trials 3 \
  --workloads B1,B2,B3,B4 \
  --assert-thresholds true \
  --markdown-out benchmarks/PUBLISHED_RESULTS.md
```

### Live API Mode (`N = 10` Trials)

```bash
OPENAI_BASE_URL=https://api.openai.com/v1 \
OPENAI_API_KEY=sk-... \
cargo run -p silicore-bench -- \
  --mode live-api \
  --trials 10 \
  --workloads B1,B2,B3,B4 \
  --reasoning-model gpt-4.1 \
  --fast-model gpt-4.1-mini \
  --reasoning-input-usd-per-1m 2.00 \
  --reasoning-cached-usd-per-1m 0.50 \
  --reasoning-output-usd-per-1m 8.00 \
  --fast-input-usd-per-1m 0.40 \
  --fast-cached-usd-per-1m 0.10 \
  --fast-output-usd-per-1m 1.60 \
  --assert-thresholds true \
  --output benchmarks/results/live-api-v0.4.json \
  --markdown-out benchmarks/PUBLISHED_RESULTS.md
```

## Published Results

See [`PUBLISHED_RESULTS.md`](PUBLISHED_RESULTS.md).
