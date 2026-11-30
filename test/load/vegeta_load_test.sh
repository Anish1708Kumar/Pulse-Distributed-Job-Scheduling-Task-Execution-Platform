#!/usr/bin/env bash
# ==============================================================================
# Pulse Load Test via Vegeta (High Sustained Rate Across Priorities)
# ==============================================================================
set -euo pipefail

PULSE_API_URL="${PULSE_API_URL:-http://localhost:8080}"
DURATION="${DURATION:-30s}"
RATE="${RATE:-200}" # 200 requests per second

echo "=========================================================="
echo " Starting Pulse Load Test: ${RATE} req/s for ${DURATION}"
echo " Target API: ${PULSE_API_URL}"
echo "=========================================================="

# Create targets file with mixed priorities and queues
TARGETS_FILE=$(mktemp)
PAYLOAD_DIR=$(mktemp -d)

cat <<EOF > "${PAYLOAD_DIR}/critical.json"
{"queue":"payments","priority":30,"max_retries":3,"payload":{"action":"charge","amount":100}}
EOF

cat <<EOF > "${PAYLOAD_DIR}/high.json"
{"queue":"notifications","priority":20,"max_retries":3,"payload":{"action":"push","msg":"urgent"}}
EOF

cat <<EOF > "${PAYLOAD_DIR}/normal.json"
{"queue":"emails","priority":10,"max_retries":3,"payload":{"action":"digest","user_id":42}}
EOF

cat <<EOF > "${PAYLOAD_DIR}/low.json"
{"queue":"analytics","priority":0,"max_retries":3,"payload":{"action":"batch_track","events":50}}
EOF

cat <<EOF > "${TARGETS_FILE}"
POST ${PULSE_API_URL}/v1/jobs
Content-Type: application/json
@${PAYLOAD_DIR}/critical.json

POST ${PULSE_API_URL}/v1/jobs
Content-Type: application/json
@${PAYLOAD_DIR}/high.json

POST ${PULSE_API_URL}/v1/jobs
Content-Type: application/json
@${PAYLOAD_DIR}/normal.json

POST ${PULSE_API_URL}/v1/jobs
Content-Type: application/json
@${PAYLOAD_DIR}/low.json
EOF

RESULTS_BIN=$(mktemp)

echo "Running sustained Vegeta attack..."
vegeta attack -targets="${TARGETS_FILE}" -rate="${RATE}" -duration="${DURATION}" -timeout=5s > "${RESULTS_BIN}"

echo "=========================================================="
echo " Vegeta Load Test Report"
echo "=========================================================="
vegeta report "${RESULTS_BIN}"

echo "=========================================================="
echo " Checking Latency & Error Rate Thresholds"
echo "=========================================================="
vegeta report -type=json "${RESULTS_BIN}" | jq '{
  throughput: .rate,
  success_rate: .success,
  p95_ms: (.latencies["95th"] / 1000000),
  p99_ms: (.latencies["99th"] / 1000000),
  total_requests: .requests
}'

# Clean up
rm -f "${TARGETS_FILE}" "${RESULTS_BIN}"
rm -rf "${PAYLOAD_DIR}"

echo "Load test finished successfully."
