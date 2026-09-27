# Pulse ⚡

> **A high-throughput, distributed job scheduling and asynchronous task execution platform in Go.**
> Engineered for fault tolerance, strict idempotency, and predictable low-latency execution under concurrent workloads.

[![Go Version](https://img.shields.io/badge/Go-1.22+-00ADD8?style=flat&logo=go)](https://go.dev)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15+-336791?style=flat&logo=postgresql)](https://www.postgresql.org)
[![Redis](https://img.shields.io/badge/Redis-7+-DC382D?style=flat&logo=redis)](https://redis.io)
[![gRPC](https://img.shields.io/badge/gRPC-v1.60+-244c5a?style=flat&logo=google)](https://grpc.io)
[![Prometheus](https://img.shields.io/badge/Metrics-Prometheus-E6522C?style=flat&logo=prometheus)](https://prometheus.io)

---

## 📌 Architecture Overview

```
                      +---------------------------------------+
                      |             Clients                   |
                      |  (REST HTTP / JSON & gRPC Protobuf)   |
                      +-------------------+-------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |               pulse-api               |
                      |   - Request Validation & Auth         |
                      |   - Atomic Idempotency Guard (Postgres)
                      |   - REST (Chi) & gRPC (Protobuf v3)   |
                      |   - Prometheus Metrics & Zerolog      |
                      +-------------------+-------------------+
                                          |
                     +--------------------+--------------------+
                     |                                         |
                     v                                         v
       +----------------------------+            +----------------------------+
       |   PostgreSQL 15+ (State)   |            |     Redis 7+ (Ready Queue) |
       | - Durable Job Record       |            | - Priority Sorted Sets     |
       | - Attempt History Log      |            | - Delayed Timers (ZSET)    |
       | - Dead Letter Quarantines  |            | - Worker Leases (Heartbeat)|
       | - Idempotency Ledgers      |            | - Distributed Locks        |
       +----------------------------+            +----------------------------+
```

---

## 🚀 Key Features (Phase 1)

1. **Durable Job State & Audit History**:
   - Backed by PostgreSQL 15+ using `pgx/v5` connection pooling.
   - Comprehensive execution history (`job_attempts`) with timestamps, outcomes, and failure diagnostics.
   - Quarantined Dead Letter Queue (`dead_letter_jobs`) with manual replay capabilities.

2. **Race-Condition-Free Idempotent Submission**:
   - Solves the classic *check-then-insert* race condition in distributed environments.
   - Employs PostgreSQL atomic `ON CONFLICT (idempotency_key) DO NOTHING` in a single CTE statement.
   - Returns `201 Created` for newly enqueued jobs and `200 OK` for duplicate submissions with the original canonical job ID.

3. **Isolated Pure State Machine**:
   - Pure, side-effect-free state transition matrix (`CanTransition`, `ValidateTransition`).
   - Guarded states: `pending` ➔ `queued` ➔ `running` ➔ `succeeded` / `failed` / `dead_lettered` / `cancelled`.
   - Clear semantics for cancelling jobs that are actively executing on worker nodes.

4. **Dual Interface: REST + gRPC**:
   - **REST (Chi v5)**: Standard HTTP endpoints for operator dashboards, webhooks, and administrative tools.
   - **gRPC (Protobuf v3)**: High-performance binary transport for low-latency internal worker dispatching and service-to-service communication.

5. **Production Observability**:
   - Structured JSON logging via `zerolog` with `request_id`, `job_id`, and `worker_id` correlation fields.
   - Prometheus metrics tracking submission rates, duration histograms, and queue depths.
   - Pre-configured Grafana dashboard.

---

## 📁 Repository Structure

```
pulse/
  cmd/
    api/              # REST + gRPC server entrypoint
    scheduler/        # Leader-elected dispatcher (cron + delayed-queue mover)
    worker/           # Worker pool binary
  internal/
    api/              # HTTP handlers, gRPC service implementation, middleware
    domain/           # Job, Attempt, Worker models & pure state machine rules
    store/            # PostgreSQL repository (pgx/v5) + in-memory mock store
    queue/            # Redis-backed priority queue & lease manager (Phase 2)
    coordination/     # Distributed lock / leader election (Phase 3)
    scheduler/        # Cron parsing & delayed-job mover (Phase 3)
    worker/           # Worker pool: claim, execute, heartbeat, ack/nack (Phase 4)
    retry/            # Backoff, jitter, retry policy, DLQ logic (Phase 5)
    metrics/          # Prometheus collectors & registry
    idempotency/      # Idempotency key validator & deterministic hash generator
  proto/
    pulse/v1/         # Protobuf definitions & generated Go stubs
  migrations/         # golang-migrate schema migrations (.up.sql / .down.sql)
  deploy/             # docker-compose, Dockerfile, Prometheus & Grafana configs
  test/
    integration/      # Real PostgreSQL & testcontainers-go integration tests
  README.md
  ARCHITECTURE.md
```

---

## 🛠️ Quickstart

### 1. Prerequisites
- **Go 1.22+**
- **Docker & Docker Compose** (optional for local full stack)
- **PostgreSQL 15+** (optional if running in demo in-memory mode)

### 2. Running Locally

```bash
# Clone the repository
git clone https://github.com/pulse-scheduler/pulse.git
cd pulse

# Run tests
go test -v ./...

# Run the API service (auto-detects PostgreSQL or boots in memory-backed mode)
go run ./cmd/api
```

### 3. Running with Docker Compose

```bash
docker compose -f deploy/docker-compose.yml up --build
```

Services exposed:
- **REST API**: `http://localhost:8080`
- **gRPC API**: `localhost:9090`
- **Prometheus**: `http://localhost:9091`
- **Grafana**: `http://localhost:3000` (admin/admin)
- **PostgreSQL**: `localhost:5432`
- **Redis**: `localhost:6379`

---

## 📡 REST API Reference

### 1. Submit a Job
`POST /v1/jobs`

```bash
curl -X POST http://localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "emails",
    "payload": {
      "to": "alex@example.com",
      "template": "welcome_email"
    },
    "priority": 10,
    "max_retries": 3,
    "delay_seconds": 0,
    "idempotency_key": "user-signup-alex-001"
  }'
```

**Response (`201 Created` on first submission; `200 OK` on duplicate submission):**
```json
{
  "job": {
    "id": "e81e3678-b1ad-4670-8d8d-d9b8971fce32",
    "queue": "emails",
    "payload": {
      "to": "alex@example.com",
      "template": "welcome_email"
    },
    "priority": 10,
    "status": "queued",
    "max_retries": 3,
    "attempt_count": 0,
    "run_after": "2026-09-27T17:40:00Z",
    "idempotency_key": "user-signup-alex-001",
    "created_at": "2026-09-27T17:40:00Z",
    "updated_at": "2026-09-27T17:40:00Z"
  },
  "created": true
}
```

### 2. Get Job Details & Attempt History
`GET /v1/jobs/{id}`

```bash
curl -X GET http://localhost:8080/v1/jobs/e81e3678-b1ad-4670-8d8d-d9b8971fce32
```

**Response (`200 OK`):**
```json
{
  "job": {
    "id": "e81e3678-b1ad-4670-8d8d-d9b8971fce32",
    "queue": "emails",
    "payload": { "to": "alex@example.com" },
    "priority": 10,
    "status": "queued",
    "attempt_count": 0
  },
  "attempts": []
}
```

### 3. List Jobs (Paginated with Filters)
`GET /v1/jobs?status=queued&queue=emails&limit=10`

### 4. Cancel a Job
`POST /v1/jobs/{id}/cancel`

```bash
curl -X POST http://localhost:8080/v1/jobs/e81e3678-b1ad-4670-8d8d-d9b8971fce32/cancel
```

### 5. Get Queue Statistics
`GET /v1/queues/{name}/stats`

```bash
curl -X GET http://localhost:8080/v1/queues/emails/stats
```

**Response (`200 OK`):**
```json
{
  "queue_name": "emails",
  "pending_count": 0,
  "queued_count": 142,
  "running_count": 8,
  "oldest_job_age_seconds": 12.4
}
```

### 6. Dead Letter Queue & Replay
- `GET /v1/dead-letters?limit=20` — List quarantined jobs.
- `POST /v1/dead-letters/{job_id}/replay` — Re-queue a failed job with reset attempt counters.

---

## ⚡ gRPC API Reference

Using [`grpcurl`](https://github.com/fullstorydev/grpcurl):

```bash
# List RPC services
grpcurl -plaintext localhost:9090 list

# Submit job via gRPC
grpcurl -plaintext -d '{
  "queue": "video-transcoding",
  "payload": "eyJ2aWRlb19pZCI6IDEyM30=",
  "priority": 50,
  "idempotency_key": "transcode-video-123"
}' localhost:9090 pulse.v1.PulseService/SubmitJob
```

---

## 🧪 Testing

```bash
# Run unit tests (state machine, REST handlers, gRPC server, concurrency deduplication)
go test -v ./internal/...

# Run integration tests against PostgreSQL (uses testcontainers-go or external Postgres)
PULSE_TEST_POSTGRES_URL="postgres://pulse:pulse_secret_password@localhost:5432/pulse?sslmode=disable" go test -v ./test/integration/...
```
