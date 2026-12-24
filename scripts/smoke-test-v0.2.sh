#!/usr/bin/env bash
set -euo pipefail

KERNEL_URL="${KERNEL_URL:-http://127.0.0.1:8080}"
REDIS_URL="${REDIS_URL:-redis://127.0.0.1:6379}"
DATABASE_URL="${DATABASE_URL:-postgres://silicore:silicore@127.0.0.1:5432/silicore}"
TARGET_DIR="${CARGO_TARGET_DIR:-target}"

PIDS=()
cleanup() {
    # Stop in reverse order (mock workers first, kernel last) so workers deregister cleanly.
    for (( idx=${#PIDS[@]}-1; idx>=0; idx-- )); do
        pid="${PIDS[idx]}"
        if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
            kill -TERM "${pid}" 2>/dev/null || true
            wait "${pid}" 2>/dev/null || true
        fi
    done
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

echo "==> Building binaries..."
cargo build --bins

echo "==> Launching silicore-kernel..."
REDIS_URL="${REDIS_URL}" DATABASE_URL="${DATABASE_URL}" \
    "${TARGET_DIR}/debug/silicore-kernel" &
PIDS+=($!)

for _ in $(seq 1 30); do
    if curl -sf "${KERNEL_URL}/healthz" >/dev/null 2>&1; then
        echo "    silicore-kernel ready: $(curl -s "${KERNEL_URL}/healthz")"
        break
    fi
    sleep 0.25
done

echo "==> Launching mock workers (fast_extract + reasoning)..."
"${TARGET_DIR}/debug/silicore-mock-worker" \
    --kernel-url "${KERNEL_URL}" \
    --capability fast_extract \
    --model-id mock-fast-v1 \
    --threads 4 \
    --latency-ms 50 &
PIDS+=($!)

"${TARGET_DIR}/debug/silicore-mock-worker" \
    --kernel-url "${KERNEL_URL}" \
    --capability reasoning \
    --model-id mock-reasoning-v1 \
    --threads 2 \
    --latency-ms 80 &
PIDS+=($!)

sleep 0.5

JOB_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
echo "==> Submitting 4-node diamond DAG (job_id=${JOB_ID})..."
curl -sf -X POST "${KERNEL_URL}/v1/jobs" \
    -H "Content-Type: application/json" \
    -d @- <<EOF
{
  "job_id": "${JOB_ID}",
  "goal": "v0.2 smoke test diamond DAG",
  "global_budget": {
    "max_tokens": 50000,
    "max_wall_time_ms": 30000,
    "max_cost_usd": 1.0
  },
  "nodes": [
    {
      "id": "root",
      "capability": "fast_extract",
      "priority": 200,
      "depends_on": [],
      "instruction": "Extract initial manifest",
      "memory_reads": [],
      "memory_writes": ["root.manifest"],
      "timeout_ms": 10000
    },
    {
      "id": "branch_a",
      "capability": "fast_extract",
      "priority": 150,
      "depends_on": ["root"],
      "instruction": "Inspect branch A",
      "memory_reads": [{ "key": "root.manifest", "max_tokens": 512, "required": true }],
      "memory_writes": ["branch_a.findings"],
      "timeout_ms": 10000
    },
    {
      "id": "branch_b",
      "capability": "fast_extract",
      "priority": 150,
      "depends_on": ["root"],
      "instruction": "Inspect branch B",
      "memory_reads": [{ "key": "root.manifest", "max_tokens": 512, "required": true }],
      "memory_writes": ["branch_b.findings"],
      "timeout_ms": 10000
    },
    {
      "id": "merge",
      "capability": "reasoning",
      "priority": 120,
      "depends_on": ["branch_a", "branch_b"],
      "instruction": "Synthesize upgrade report",
      "memory_reads": [
        { "key": "branch_a.findings", "max_tokens": 512, "required": true },
        { "key": "branch_b.findings", "max_tokens": 512, "required": true }
      ],
      "memory_writes": ["report.final"],
      "timeout_ms": 15000
    }
  ]
}
EOF
echo ""

echo "==> Polling job completion..."
for _ in $(seq 1 60); do
    BODY="$(curl -sf "${KERNEL_URL}/v1/jobs/${JOB_ID}")"
    STATUS="$(python3 -c 'import json, sys; print(json.loads(sys.stdin.read())["status"])' <<< "${BODY}")"
    if [[ "${STATUS}" == "COMPLETED" ]]; then
        echo "==> Job completed!"
        python3 - <<PYEOF
import json
data = json.loads('''${BODY}''')
assert data["status"] == "COMPLETED", data
assert data["routing_tokens"] == 0, f"expected routing_tokens=0, got {data['routing_tokens']}"
nodes = {n["id"]: n["state"] for n in data["nodes"]}
assert nodes == {
    "root": "COMPLETED",
    "branch_a": "COMPLETED",
    "branch_b": "COMPLETED",
    "merge": "COMPLETED",
}, nodes
artifacts = {a["key"]: a["version"] for a in data["artifacts"]}
assert artifacts == {
    "root.manifest": 1,
    "branch_a.findings": 1,
    "branch_b.findings": 1,
    "report.final": 1,
}, artifacts
print(json.dumps(data, indent=2))
print("SMOKE TEST PASSED!")
PYEOF
        exit 0
    elif [[ "${STATUS}" == "FAILED" ]]; then
        echo "ERROR: Job failed: ${BODY}" >&2
        exit 1
    fi
    sleep 0.25
done

echo "ERROR: Timed out waiting for job ${JOB_ID}" >&2
exit 1
