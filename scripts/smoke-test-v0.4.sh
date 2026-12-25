#!/usr/bin/env bash
set -euo pipefail

KERNEL_URL="${KERNEL_URL:-http://127.0.0.1:8080}"
REDIS_URL="${REDIS_URL:-redis://127.0.0.1:6379}"
DATABASE_URL="${DATABASE_URL:-postgres://silicore:silicore@127.0.0.1:5432/silicore}"
TARGET_DIR="${CARGO_TARGET_DIR:-target}"
TMP_MCP_CONFIG="$(mktemp -t silicore-mcp-v04.XXXXXX.json)"
SSE_LOG="$(mktemp -t silicore-sse-v04.XXXXXX.log)"
BENCH_JSON="$(mktemp -t silicore-bench-v04.XXXXXX.json)"
BENCH_MD="$(mktemp -t silicore-bench-v04.XXXXXX.md)"

PIDS=()
SSE_PID=""
cleanup() {
    if [[ -n "${SSE_PID}" ]] && kill -0 "${SSE_PID}" 2>/dev/null; then
        kill -TERM "${SSE_PID}" 2>/dev/null || true
        wait "${SSE_PID}" 2>/dev/null || true
    fi
    for (( idx=${#PIDS[@]}-1; idx>=0; idx-- )); do
        pid="${PIDS[idx]}"
        if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
            kill -TERM "${pid}" 2>/dev/null || true
            wait "${pid}" 2>/dev/null || true
        fi
    done
    rm -f "${TMP_MCP_CONFIG}" "${SSE_LOG}" "${BENCH_JSON}" "${BENCH_MD}"
}
trap cleanup EXIT

if [[ "${SILICORE_SKIP_DOCKER_COMPOSE:-0}" != "1" ]]; then
    echo "==> Starting Redis & PostgreSQL via Docker Compose..."
    docker compose up -d

    echo "==> Waiting for Redis & PostgreSQL healthchecks..."
    for _ in $(seq 1 30); do
        redis_ok="$(docker compose exec -T redis redis-cli ping 2>/dev/null || true)"
        pg_ok="$(docker compose exec -T postgres pg_isready -U silicore -d silicore 2>/dev/null || true)"
        if [[ "${redis_ok}" == "PONG" && "${pg_ok}" == *"accepting connections"* ]]; then
            echo "    Backing stores healthy."
            break
        fi
        sleep 1
    done
fi

echo "==> Building workspace binaries..."
cargo build --bins

MOCK_MCP_BIN="$(realpath "${TARGET_DIR}/debug/silicore-mock-mcp")"
cat > "${TMP_MCP_CONFIG}" <<EOF
{
  "bus_defaults": {
    "max_io_rounds": 8,
    "spill_preview_bytes": 1024
  },
  "servers": [
    {
      "server_id": "bench_mcp",
      "transport": {
        "type": "stdio",
        "command": "${MOCK_MCP_BIN}",
        "args": ["--emit-stderr"],
        "env_allowlist": [],
        "env_secret_refs": {},
        "shutdown_grace_ms": 2000
      },
      "limits": {
        "max_concurrent_calls": 16,
        "requests_per_second": 100,
        "burst": 40,
        "default_timeout_ms": 5000,
        "max_response_bytes": 65536
      },
      "circuit_breaker": {
        "failure_threshold": 5,
        "window_ms": 30000,
        "cooldown_ms": 15000
      },
      "tool_policies": {}
    }
  ]
}
EOF

echo "==> Launching silicore-kernel with SILICORE_MCP_CONFIG=${TMP_MCP_CONFIG}..."
REDIS_URL="${REDIS_URL}" DATABASE_URL="${DATABASE_URL}" SILICORE_MCP_CONFIG="${TMP_MCP_CONFIG}" \
    "${TARGET_DIR}/debug/silicore-kernel" &
PIDS+=($!)

for _ in $(seq 1 40); do
    if curl -sf "${KERNEL_URL}/healthz" >/dev/null 2>&1; then
        HEALTH="$(curl -s "${KERNEL_URL}/healthz")"
        echo "    silicore-kernel ready: ${HEALTH}"
        python3 -c 'import json, sys; h = json.loads(sys.argv[1]); assert h["version"] == "0.4.0", h' "${HEALTH}"
        break
    fi
    sleep 0.25
done

echo "==> Waiting for MCP peripheral 'bench_mcp' to reach READY..."
for _ in $(seq 1 40); do
    SERVERS="$(curl -sf "${KERNEL_URL}/v1/mcp/servers")"
    READY="$(python3 -c 'import json, sys; s = json.loads(sys.argv[1]); print(any(x["server_id"]=="bench_mcp" and x["status"]=="READY" for x in s))' "${SERVERS}")"
    if [[ "${READY}" == "True" ]]; then
        echo "    MCP servers: ${SERVERS}"
        break
    fi
    sleep 0.2
done

echo "==> Starting live SSE telemetry capture..."
curl -sS -N "${KERNEL_URL}/v1/telemetry/stream" > "${SSE_LOG}" &
SSE_PID=$!
sleep 0.5

echo "==> Running silicore-bench (deterministic-mock, trials=2, B1..B4, --assert-thresholds)..."
"${TARGET_DIR}/debug/silicore-bench" \
    --mode deterministic-mock \
    --trials 2 \
    --workloads B1,B2,B3,B4 \
    --kernel-url "${KERNEL_URL}" \
    --redis-url "${REDIS_URL}" \
    --database-url "${DATABASE_URL}" \
    --mcp-server-id bench_mcp \
    --assert-thresholds true \
    --output "${BENCH_JSON}" \
    --markdown-out "${BENCH_MD}"

# Allow the async PostgreSQL archiver consumer group to flush the final batch.
sleep 1.0

if [[ -n "${SSE_PID}" ]] && kill -0 "${SSE_PID}" 2>/dev/null; then
    kill -TERM "${SSE_PID}" 2>/dev/null || true
    wait "${SSE_PID}" 2>/dev/null || true
fi
SSE_PID=""

echo "==> Verifying SSE snapshot + monotonic delta ordering..."
python3 - "${SSE_LOG}" <<'PYEOF'
import json, sys

path = sys.argv[1]
with open(path, "r", encoding="utf-8") as fh:
    raw = fh.read()

blocks = [b.strip() for b in raw.split("\n\n") if b.strip() and not b.strip().startswith(":")]
assert len(blocks) >= 2, f"expected >= 2 SSE blocks (snapshot + telemetry), got {len(blocks)}"

def parse_block(block):
    ev = None
    data_lines = []
    for line in block.splitlines():
        if line.startswith("event:"):
            ev = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    return ev, "\n".join(data_lines)

first_ev, first_data = parse_block(blocks[0])
assert first_ev == "snapshot", f"expected first SSE event to be 'snapshot', got {first_ev!r}"
snapshot = json.loads(first_data)
prev_seq = int(snapshot["snapshot_seq_id"])

tel_count = 0
for b in blocks[1:]:
    ev, data = parse_block(b)
    if ev != "telemetry":
        continue
    payload = json.loads(data)
    seq_id = int(payload["seq_id"])
    assert seq_id > prev_seq, f"non-monotonic SSE seq_id: {seq_id} <= {prev_seq}"
    prev_seq = seq_id
    tel_count += 1

assert tel_count > 0, "expected at least one event: telemetry frame after snapshot"
print(f"    SSE verified: snapshot_seq_id={snapshot['snapshot_seq_id']}, telemetry_frames={tel_count}, last_seq_id={prev_seq}")
PYEOF

echo "==> Verifying Prometheus /metrics..."
METRICS="$(curl -sf "${KERNEL_URL}/metrics")"
python3 - <<PYEOF
import math
raw = """${METRICS}"""
required = [
    "silicore_sched_overhead_ratio",
    "silicore_core_utilization_ratio",
    "silicore_smt_io_hiding_ratio",
    "silicore_prompt_cache_hit_ratio",
    "silicore_l3_hit_ratio",
    "silicore_cas_conflict_rate",
    "silicore_routing_tokens_total",
]
found = {}
for line in raw.splitlines():
    if not line or line.startswith("#"):
        continue
    name_part, val_part = line.rsplit(" ", 1)
    val = float(val_part)
    assert math.isfinite(val), f"non-finite metric {name_part}={val_part}"
    base_name = name_part.split("{", 1)[0]
    found[base_name] = val

for r in required:
    assert r in found, f"missing required Prometheus metric: {r}"
assert found["silicore_routing_tokens_total"] == 0.0, f"expected routing_tokens_total == 0, got {found['silicore_routing_tokens_total']}"
print("    Prometheus /metrics verified: all 7 RFC-004 metrics finite, routing_tokens_total == 0")
PYEOF

echo "==> Verifying PostgreSQL silicore_telemetry_events archive..."
if [[ "${SILICORE_SKIP_DOCKER_COMPOSE:-0}" == "1" ]]; then
    PG_COUNT="$(PGPASSWORD=silicore psql -h 127.0.0.1 -U silicore -d silicore -tAc \
        "SELECT COUNT(*) FROM silicore_telemetry_events;" | tr -d '[:space:]')"
else
    PG_COUNT="$(docker compose exec -T postgres psql -U silicore -d silicore -tAc \
        "SELECT COUNT(*) FROM silicore_telemetry_events;" | tr -d '[:space:]')"
fi
echo "    Archived rows in silicore_telemetry_events: ${PG_COUNT}"
if [[ -z "${PG_COUNT}" || "${PG_COUNT}" -le 0 ]]; then
    echo "ERROR: expected silicore_telemetry_events row count > 0" >&2
    exit 1
fi

echo "SMOKE TEST v0.4.0 PASSED!"
