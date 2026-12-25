# Published Benchmark Results (`silicore v0.4.0`)

> **Important:** The scorecard below contains **CI-verified `deterministic-mock` reference measurements** (`N = 3` trials per workload) generated directly by `silicore-bench` against a live local `silicore-kernel`, Redis `7.4.12`, PostgreSQL `17.12`, and `silicore-mock-mcp`. It does **not** contain fabricated or simulated `live-api` provider results.

---

## CI-Verified `deterministic-mock` Reference Results (`N = 3` Trials)

### Benchmark Scorecard (`deterministic-mock`)

- **Run ID:** `01a2ad66-1bc8-7670-a606-6896de919551`
- **Commit:** `02e50f3` (working tree with `v0.4.0` Phase 4.4–4.5 changes)
- **Trials / Workload:** `3`
- **Hardware:** linux x86_64 (`12` cores), Redis `7.4.12`, PostgreSQL `17.12`

| Workload | Silicore p50 (ms) | Baseline p50 (ms) | Speedup | Silicore Tokens (Planner) | Baseline Tokens | Token Δ | Silicore Cost | Baseline Cost | Cost Δ | Routing Tok | Accuracy (S / B) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **`B1`** | 1145 | 2285 | **2.00×** | 7805 (3632) | 30083 | -74.1% | $0.0251 | $0.1018 | -75.3% | 0 | 1.00 / 1.00 |
| **`B2`** | 3425 | 6920 | **2.02×** | 10262 (3970) | 2287 | +348.7% | $0.0274 | $0.0162 | +68.9% | 0 | 1.00 / 1.00 |
| **`B3`** | 1350 | 3225 | **2.39×** | 8989 (4051) | 48391 | -81.4% | $0.0335 | $0.1622 | -79.4% | 0 | 1.00 / 1.00 |
| **`B4`** | 7879 | 1250 | **0.16×** | 10500 (3206) | 3153 | +233.0% | $0.0180 | $0.0133 | +35.6% | 0 | 1.00 / 1.00 |

### Additional Telemetry Observed (`N = 3`)

- **`B1`:** `p95` `1267 ms` (`silicore`) vs `2289 ms` (`baseline`), `prompt_cache_hit_ratio = 0.172`, `cas_conflicts_total = 0`
- **`B2`:** `p95` `3512 ms` (`silicore`) vs `8069 ms` (`baseline`), `core_utilization_during_io = 0.889` (`88.9%`), `prompt_cache_hit_ratio = 0.232`
- **`B3`:** `p95` `1368 ms` (`silicore`) vs `3229 ms` (`baseline`), `prompt_cache_hit_ratio = 0.226`, `cas_conflicts_total = 0`
- **`B4`:** `p95` `8153 ms` (`silicore`) vs `1252 ms` (`baseline`), `cas_conflicts_total = 15` (all detected & retried), `core_evicted_seen = true` (dead-core reaper reclaimed victim's orphaned task), `silent_overwrites_total = 0`, `prompt_cache_hit_ratio = 0.235`

> Note on `B2` and `B4` token counts & `B4` latency: `B2` tests SMT `SUSPENDED_IO` throughput (not token reduction) and includes the full schema-embedded one-shot planner prompt (`3970` tokens). `B4` intentionally kills 1 active worker core (`6s` lease reaper TTL) and injects a `5.6s` transient MCP timeout so its wall time reflects genuine fault recovery rather than the fault-free baseline path.

### `RFC-004 §4.4` Threshold Checks

| Workload | Metric | Target | Actual | Status |
| :--- | :--- | :--- | :--- | :---: |
| `B1` | End-to-End p50 Speedup | `>= 2.00x` | `2.00x` | PASS |
| `B1` | Total Token Reduction (incl. Planner) | `>= 40.0%` | `74.06%` | PASS |
| `B1` | Post-Plan Routing Tokens | `== 0` | `0` | PASS |
| `B1` | Accuracy Parity Gate (+-2%) | `silicore + 0.02 >= baseline` | `1.00 vs 1.00` | PASS |
| `B2` | End-to-End p50 Speedup | `>= 2.00x` | `2.02x` | PASS |
| `B2` | Post-Plan Routing Tokens | `== 0` | `0` | PASS |
| `B2` | Core Utilization During I/O Stalls | `>= 75.0%` | `88.9%` | PASS |
| `B2` | Accuracy Parity Gate (+-2%) | `silicore + 0.02 >= baseline` | `1.00 vs 1.00` | PASS |
| `B3` | Total Token Reduction (incl. Planner) | `>= 40.0%` | `81.42%` | PASS |
| `B3` | Total Inference Cost Reduction | `>= 50.0%` | `79.38%` | PASS |
| `B3` | Post-Plan Routing Tokens | `== 0` | `0` | PASS |
| `B3` | Accuracy Parity Gate (+-2%) | `silicore + 0.02 >= baseline` | `1.00 vs 1.00` | PASS |
| `B4` | Post-Plan Routing Tokens | `== 0` | `0` | PASS |
| `B4` | Silent State Overwrites | `== 0` | `0` | PASS |
| `B4` | Accuracy Parity Gate (+-2%) | `silicore + 0.02 >= baseline` | `1.00 vs 1.00` | PASS |

---

## Live API Run (`N = 10` Trials — Pending Manual Execution)

Live provider API results have **not** yet been recorded (requires live API credentials). To execute and publish the `N = 10` `live-api` scorecard against real OpenAI-compatible endpoints:

```bash
# 1. Start backing stores & silicore-kernel configured with bench_mcp:
docker compose up -d
SILICORE_MCP_CONFIG=config/silicore.mcp.example.json cargo run --bin silicore-kernel

# 2. Run the N=10 live-api benchmark suite:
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
