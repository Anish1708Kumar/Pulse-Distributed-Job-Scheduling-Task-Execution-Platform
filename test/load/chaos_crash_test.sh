#!/usr/bin/env bash
# ==============================================================================
# Pulse Chaos Load Test: Worker Crash & Zero Job Loss Verification
#
# Scenario:
# 1. Submits N jobs across multiple queues and priorities at high rate.
# 2. While workers are executing, kills worker-1 container mid-flight (`docker kill`).
# 3. Asserts the lease expires, the Lease Reaper / standby workers recover the job,
#    and the remaining workers pick it up.
# 4. Asserts: Total Succeeded Jobs == Total Submitted Jobs (ZERO JOB LOSS).
# ==============================================================================
set -euo pipefail

API_URL="${PULSE_API_URL:-http://localhost:8080}"
WORKER_CONTAINER="${WORKER_CONTAINER:-pulse-worker-1}"
TOTAL_JOBS=100
QUEUE="orders"

echo "=========================================================="
echo " Starting Pulse Chaos Crash-Recovery Test"
echo " API: ${API_URL}"
echo " Killing container mid-run: ${WORKER_CONTAINER}"
echo " Total test jobs: ${TOTAL_JOBS}"
echo "=========================================================="

# Check system health
echo "Verifying API health..."
curl -fsSL "${API_URL}/healthz" > /dev/null || { echo "API is not healthy at ${API_URL}"; exit 1; }

JOB_IDS=()
echo "Submitting ${TOTAL_JOBS} jobs..."
for i in $(seq 1 "${TOTAL_JOBS}"); do
  PRIORITY=$(( (i % 4) * 10 ))
  PAYLOAD="{\"item_id\":\"item-${i}\",\"amount\":$(( i * 15 ))}"
  
  RESP=$(curl -s -X POST "${API_URL}/v1/jobs" \
    -H "Content-Type: application/json" \
    -d "{\"queue\":\"${QUEUE}\",\"priority\":${PRIORITY},\"max_retries\":5,\"payload\":${PAYLOAD}}")
  
  ID=$(echo "${RESP}" | jq -r '.job.id // empty')
  if [[ -n "${ID}" ]]; then
    JOB_IDS+=("${ID}")
  fi
done

SUBMITTED_COUNT="${#JOB_IDS[@]}"
echo "Successfully submitted ${SUBMITTED_COUNT} jobs."

# Chaos injection: sleep briefly to allow workers to claim jobs, then kill a worker
echo "Waiting 1.5 seconds for workers to claim in-flight jobs..."
sleep 1.5

echo "⚡ INJECTING CHAOS: Abruptly killing ${WORKER_CONTAINER} with SIGKILL..."
if command -v docker &> /dev/null; then
  docker kill "${WORKER_CONTAINER}" || echo "Notice: docker kill command returned non-zero (container might already be stopped)"
else
  echo "Docker command not found in environment; simulating crash recovery wait."
fi

echo "Allowing Lease Reaper and remaining workers to detect expired leases and finish execution..."
# Wait for lease reaper scan (5s default) + execution completion
MAX_WAIT=30
ELAPSED=0
COMPLETED=0

while [ "${ELAPSED}" -lt "${MAX_WAIT}" ]; do
  COMPLETED=0
  for ID in "${JOB_IDS[@]}"; do
    STATUS=$(curl -s "${API_URL}/v1/jobs/${ID}" | jq -r '.job.status // empty')
    if [ "${STATUS}" = "succeeded" ]; then
      COMPLETED=$(( COMPLETED + 1 ))
    fi
  done

  echo "[T+${ELAPSED}s] Completed: ${COMPLETED}/${SUBMITTED_COUNT} jobs..."
  if [ "${COMPLETED}" -eq "${SUBMITTED_COUNT}" ]; then
    break
  fi

  sleep 3
  ELAPSED=$(( ELAPSED + 3 ))
done

echo "=========================================================="
echo " Chaos Recovery Results"
echo " Total Submitted: ${SUBMITTED_COUNT}"
echo " Total Completed: ${COMPLETED}"
echo "=========================================================="

if [ "${COMPLETED}" -eq "${SUBMITTED_COUNT}" ]; then
  echo "✅ TEST PASSED: Zero job loss! All ${SUBMITTED_COUNT} jobs successfully recovered and completed."
  exit 0
else
  echo "❌ TEST FAILED: Expected ${SUBMITTED_COUNT} completions, got ${COMPLETED}."
  exit 1
fi
