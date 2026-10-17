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

## 🚀 Key Features

### Phase 1 — Durable Storage, Data Model & Submission
1. **Durable Job State & Audit History**: PostgreSQL 15+ (`pgx/v5`) storage with attempt logs and Dead Letter Queue.
2. **Race-Condition-Free Idempotent Submission**: Atomic CTE with `ON CONFLICT DO NOTHING` in a single query.
3. **Pure State Machine**: Monotonically guarded transitions with running job cancel semantics.
4. **Dual Interface**: REST (`Chi v5`) and gRPC (`Protobuf v3`).

### Phase 2 — Priority Queues, Delayed Jobs & Leader-Elected Scheduler
5. **Redis-Backed Ready Queues with Starvation Avoidance**:
   - 4 Priority tiers: `critical` (weight 8), `high` (weight 4), `normal` (weight 2), `low` (weight 1).
   - **Weighted Round-Robin (WRR)** ensures high priority preference while mathematically eliminating starvation of lower priority workloads.
6. **Delayed Job Execution**:
   - Scheduled in Redis Sorted Set (`pulse:delayed:{queue}`) scored by millisecond execution timestamp.
   - Completely invisible to workers until due.
   - Atomic Lua script batch promotion from delayed set to ready lists prevents race conditions.
7. **Stateless Cron Scheduling**:
   - Parses standard cron expressions using `robfig/cron/v3` as a stateless calculator (`NextRun`).
   - Spawns immutable, concrete child job rows with deterministic idempotency keys (`cron:<parent>:<timestamp>`).
8. **Distributed Leader Election & Automatic Failover**:
   - Redis distributed lease lock with TTL and periodic heartbeat renewal.
   - Standby scheduler instances continuously monitor leadership and take over smoothly within the TTL upon leader crash.

### Phase 3 — Worker Pool, Leases, Heartbeats & Crash Recovery
9. **Decoupled Puller-to-Executor Worker Pool**:
   - High-throughput concurrency with buffered work channel decoupling Redis network calls from CPU/IO-bound task execution.
10. **Atomic Pop-and-Lease with Heartbeats**:
    - Atomic Redis Lua script eliminates double-claims and lost jobs.
    - Active workers renew execution leases periodically while checking PostgreSQL for cancellation signals.
11. **Crash Fault-Tolerance & Automated Lease Reaper**:
    - Background `LeaseReaper` automatically discovers orphaned jobs whose worker processes crashed (OOM, SIGKILL, hardware drop) and safely reclaims them.
12. **Exponential Backoff with Full Jitter & DLQ Routing**:
    - Avoids thundering herd stampedes by adding randomized jitter.
    - Quarantines poison pills into `dead_letter_jobs` upon exhausting retry budgets.
13. **Worker Registry & Graceful Draining (SIGTERM)**:
    - Nodes register health and status in PostgreSQL (`active`, `draining`, `dead`).
    - Draining stops pulling new jobs while allowing in-flight tasks up to a grace period to complete cleanly.
14. **Per-Queue Concurrency Limits**:
    - Redis-backed distributed semaphores prevent noisy neighbor queues from monopolizing worker pool capacity.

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
