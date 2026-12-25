#!/usr/bin/env bash
set -euo pipefail

LIVE_MODE=0
if [[ "${1:-}" == "--live" ]]; then
    LIVE_MODE=1
fi

KERNEL_URL="${KERNEL_URL:-http://127.0.0.1:8080}"
REDIS_URL="${REDIS_URL:-redis://127.0.0.1:6379}"
DATABASE_URL="${DATABASE_URL:-postgres://silicore:silicore@127.0.0.1:5432/silicore}"
TARGET_DIR="${CARGO_TARGET_DIR:-target}"
TMP_MCP_CONFIG="$(mktemp -t silicore-mcp-smoke.XXXXXX.json)"

PIDS=()
cleanup() {
    for (( idx=${#PIDS[@]}-1; idx>=0; idx-- )); do
        pid="${PIDS[idx]}"
        if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
            kill -TERM "${pid}" 2>/dev/null || true
            wait "${pid}" 2>/dev/null || true
        fi
    done
    rm -f "${TMP_MCP_CONFIG}"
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

MOCK_MCP_BIN="$(realpath "${TARGET_DIR}/debug/silicore-mock-mcp")"
cat > "${TMP_MCP_CONFIG}" <<EOF
{
  "bus_defaults": {
    "max_io_rounds": 8,
    "spill_preview_bytes": 1024
  },
  "servers": [
    {
      "server_id": "mock",
      "transport": {
        "type": "stdio",
        "command": "${MOCK_MCP_BIN}",
        "args": ["--oversized-bytes", "70000", "--emit-stderr"],
        "env_allowlist": [],
        "env_secret_refs": {},
        "shutdown_grace_ms": 2000
      },
      "limits": {
        "max_concurrent_calls": 8,
        "requests_per_second": 50,
        "burst": 20,
        "default_timeout_ms": 5000,
        "max_response_bytes": 4096
      },
      "circuit_breaker": {
        "failure_threshold": 5,
        "window_ms": 30000,
        "cooldown_ms": 15000
      },
      "tool_policies": {
        "destructive_wipe": {
          "requires_explicit_grant": true,
          "timeout_ms": 2000
        }
      }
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
        python3 -c 'import json, sys; h = json.loads(sys.argv[1]); assert tuple(int(p) for p in h["version"].split(".")[:2]) >= (0, 3), h' "${HEALTH}"
        break
    fi
    sleep 0.25
done

echo "==> Waiting for MCP peripheral 'mock' to reach READY..."
for _ in $(seq 1 40); do
    SERVERS="$(curl -sf "${KERNEL_URL}/v1/mcp/servers")"
    READY="$(python3 -c 'import json, sys; s = json.loads(sys.argv[1]); print(any(x["server_id"]=="mock" and x["status"]=="READY" for x in s))' "${SERVERS}")"
    if [[ "${READY}" == "True" ]]; then
        echo "    MCP servers: ${SERVERS}"
        break
    fi
    sleep 0.2
done

if [[ "${LIVE_MODE}" -eq 1 ]]; then
    if [[ -z "${SILICORE_LIVE_MODEL:-}" ]]; then
        echo "ERROR: --live requires SILICORE_LIVE_MODEL to be set" >&2
        exit 1
    fi
    echo "==> Running v0.3.0 --live smoke test with model=${SILICORE_LIVE_MODEL}..."
    "${TARGET_DIR}/debug/silicore-llm-worker" \
        --kernel-url "${KERNEL_URL}" \
        --model-id "${SILICORE_LIVE_MODEL}" \
        --capability fast_extract \
        --threads 2 &
    PIDS+=($!)

    "${TARGET_DIR}/debug/silicore-llm-worker" \
        --kernel-url "${KERNEL_URL}" \
        --model-id "${SILICORE_LIVE_MODEL}" \
        --capability reasoning \
        --threads 1 &
    PIDS+=($!)

    sleep 0.5
    JOB_OUT="$("${TARGET_DIR}/debug/silicore-plan" \
        --kernel-url "${KERNEL_URL}" \
        --model-id "${SILICORE_LIVE_MODEL}" \
        --goal "Inspect the mock MCP echo tool and summarize its response" \
        --wait)"
    echo "${JOB_OUT}"
    python3 -c 'import json, sys; d = json.loads(sys.stdin.read()); assert d["status"] == "COMPLETED" and d["routing_tokens"] == 0, d; print("LIVE SMOKE TEST v0.3.0 PASSED!")' <<< "${JOB_OUT}"
    exit 0
fi

echo "==> Launching 1-thread fast_extract mock worker (--exercise-mcp --mcp-delay-ms 1200) + reasoning worker..."
"${TARGET_DIR}/debug/silicore-mock-worker" \
    --kernel-url "${KERNEL_URL}" \
    --capability fast_extract \
    --model-id mock-fast-smt-v1 \
    --threads 1 \
    --latency-ms 40 \
    --exercise-mcp \
    --mcp-delay-ms 1200 &
PIDS+=($!)

"${TARGET_DIR}/debug/silicore-mock-worker" \
    --kernel-url "${KERNEL_URL}" \
    --capability reasoning \
    --model-id mock-reasoning-v1 \
    --threads 1 \
    --latency-ms 60 &
PIDS+=($!)

sleep 0.5

JOB_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
echo "==> Submitting 4-node mixed I/O + compute + spill DAG (job_id=${JOB_ID})..."
curl -sf -X POST "${KERNEL_URL}/v1/jobs" \
    -H "Content-Type: application/json" \
    -d @- <<EOF
{
  "job_id": "${JOB_ID}",
  "goal": "v0.3 smoke test SMT I/O hiding and response spill",
  "global_budget": {
    "max_tokens": 100000,
    "max_wall_time_ms": 30000,
    "max_cost_usd": 1.0
  },
  "nodes": [
    {
      "id": "slow_mcp_echo",
      "capability": "fast_extract",
      "priority": 120,
      "depends_on": [],
      "instruction": "Call slow mock:echo tool",
      "memory_reads": [],
      "memory_writes": ["echo.out"],
      "mcp_permissions": ["mock:echo"],
      "timeout_ms": 10000
    },
    {
      "id": "oversized_blob",
      "capability": "fast_extract",
      "priority": 110,
      "depends_on": [],
      "instruction": "Call mock:read_blob to trigger spill",
      "memory_reads": [],
      "memory_writes": ["blob.out"],
      "mcp_permissions": ["mock:read_blob"],
      "timeout_ms": 10000
    },
    {
      "id": "fast_compute",
      "capability": "fast_extract",
      "priority": 100,
      "depends_on": [],
      "instruction": "Run pure compute while MCP calls suspend",
      "memory_reads": [],
      "memory_writes": ["compute.out"],
      "mcp_permissions": [],
      "timeout_ms": 10000
    },
    {
      "id": "final_merge",
      "capability": "reasoning",
      "priority": 150,
      "depends_on": ["slow_mcp_echo", "oversized_blob", "fast_compute"],
      "instruction": "Synthesize all results",
      "memory_reads": [
        { "key": "echo.out", "max_tokens": 512, "required": true },
        { "key": "blob.out", "max_tokens": 512, "required": true },
        { "key": "compute.out", "max_tokens": 512, "required": true }
      ],
      "memory_writes": ["report.v03"],
      "mcp_permissions": [],
      "timeout_ms": 15000
    }
  ]
}
EOF
echo ""

echo "==> Polling job completion..."
for _ in $(seq 1 80); do
    BODY="$(curl -sf "${KERNEL_URL}/v1/jobs/${JOB_ID}")"
    STATUS="$(python3 -c 'import json, sys; print(json.loads(sys.stdin.read())["status"])' <<< "${BODY}")"
    if [[ "${STATUS}" == "COMPLETED" ]]; then
        echo "==> Job completed!"
        python3 - <<PYEOF
import json
data = json.loads('''${BODY}''')
assert data["status"] == "COMPLETED", data
assert data["routing_tokens"] == 0, f"expected routing_tokens=0, got {data['routing_tokens']}"
nodes = {n["id"]: (n["state"], n["attempt"]) for n in data["nodes"]}
assert nodes == {
    "slow_mcp_echo": ("COMPLETED", 1),
    "oversized_blob": ("COMPLETED", 1),
    "fast_compute": ("COMPLETED", 1),
    "final_merge": ("COMPLETED", 1),
}, nodes
print(json.dumps(data, indent=2))
PYEOF
        if [[ "${SILICORE_SKIP_DOCKER_COMPOSE:-0}" != "1" ]]; then
            LEFTOVER_CONT="$(docker compose exec -T redis redis-cli KEYS "silicore:job:${JOB_ID}:cont:*" | tr -d '\r\n')"
            LEFTOVER_IO="$(docker compose exec -T redis redis-cli KEYS "silicore:job:${JOB_ID}:io:*" | tr -d '\r\n')"
            if [[ -n "${LEFTOVER_CONT}" || -n "${LEFTOVER_IO}" ]]; then
                echo "ERROR: leftover Redis IO keys: cont=${LEFTOVER_CONT} io=${LEFTOVER_IO}" >&2
                exit 1
            fi
            SPILL_LEN="$(docker compose exec -T postgres psql -U silicore -d silicore -tAc \
                "SELECT COALESCE(MAX(length(payload)), 0) FROM silicore_artifacts WHERE job_id = '${JOB_ID}' AND artifact_key LIKE 'sys.mcp_spill.%';" | tr -d '[:space:]')"
            PG_STATUS="$(docker compose exec -T postgres psql -U silicore -d silicore -tAc \
                "SELECT status FROM silicore_jobs WHERE job_id = '${JOB_ID}';" | tr -d '[:space:]')"
            echo "    Postgres job status=${PG_STATUS}, max spilled payload bytes=${SPILL_LEN}"
            if [[ "${PG_STATUS}" != "COMPLETED" || "${SPILL_LEN}" -le 65536 ]]; then
                echo "ERROR: expected COMPLETED and spilled payload > 65536 bytes" >&2
                exit 1
            fi
        fi
        echo "SMOKE TEST v0.3.0 PASSED!"
        exit 0
    elif [[ "${STATUS}" == "FAILED" ]]; then
        echo "ERROR: Job failed: ${BODY}" >&2
        exit 1
    fi
    sleep 0.25
done

echo "ERROR: Timed out waiting for job ${JOB_ID}" >&2
exit 1
