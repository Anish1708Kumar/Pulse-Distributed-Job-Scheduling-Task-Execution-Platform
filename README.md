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

```mermaid
flowchart TD
    subgraph Clients["Clients & Upstream Services"]
        C1["External Webhooks / Admin (REST API)"] -->|HTTP / JSON| API["pulse-api (:8080)"]
        C2["Internal Microservices (gRPC)"] -->|gRPC / Protobuf| API
    end

    subgraph StateStorage["Durable State Layer"]
        API -->|Atomic CTE Upsert / Durable Log| PG[("PostgreSQL 15+\n(Jobs, Attempts, DLQ, Idempotency)")]
    end

    subgraph QueueBroker["In-Memory Priority & Timing Broker"]
        API -.->|Enqueue Ready / Delayed| RZ["Redis 7+ Ready Queues\n(Lists by Priority: Critical/High/Normal/Low\n& Delayed Sorted Sets)"]
        SCHED1["pulse-scheduler-1\n(Active Leader)"] -.->|Atomic Lua Promotion / Cron Spawn| RZ
        SCHED2["pulse-scheduler-2\n(Standby Node)"] -.->|Standby Heartbeat Monitoring| RZ
    end

    subgraph Execution["Stateless Worker Pool"]
        RZ -.->|Atomic Lua Pop-and-Lease| W1["Worker Node 1 (:8081)\n(Puller -> WorkChan -> Executors)"]
        RZ -.->|Atomic Lua Pop-and-Lease| W2["Worker Node 2 (:8081)\n(Puller -> WorkChan -> Executors)"]
        W1 -->|Log Attempts & Heartbeats| PG
        W2 -->|Log Attempts & Heartbeats| PG
    end

    subgraph Monitoring["Observability & Diagnostics"]
        API -->|Scrape :8080/metrics| PROM["Prometheus (:9090)"]
        W1 -->|Scrape :8081/metrics| PROM
        W2 -->|Scrape :8081/metrics| PROM
        SCHED1 -->|Scrape :8082/metrics| PROM
        SCHED2 -->|Scrape :8082/metrics| PROM
        PROM -->|Auto Provisioned| GRAF["Grafana Dashboard (:3000)"]
    end
```

---

## 🚀 Key Features

### Phase 1 — Durable Storage, Data Model & Submission
1. **Durable Job State & Audit History**: PostgreSQL 15+ (`pgx/v5`) storage with attempt logs and Dead Letter Queue.
2. **Idempotent Submission** uses a PostgreSQL unique constraint and `ON CONFLICT DO NOTHING`. If a concurrent insert wins just after the query takes its snapshot, the store retries with a fresh snapshot to read the existing job.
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

### Phase 4 — Observability, Metrics & Grafana Dashboard
15. **Comprehensive Prometheus Instrumentation**:
    - **Counters**: `pulse_job_submitted_total`, `pulse_job_succeeded_total`, `pulse_job_failed_total`, `pulse_job_retried_total`, `pulse_job_dead_lettered_total`.
    - **Gauges**: `pulse_queue_depth` (by priority tier: critical, high, normal, low), `pulse_queue_delayed_depth`, `pulse_job_in_flight`, `pulse_worker_active`.
    - **Histograms**: Pure execution latency (`pulse_job_execution_duration_seconds`), queue wait time (`pulse_job_queue_wait_duration_seconds`), and end-to-end turnaround (`pulse_job_e2e_duration_seconds`).
16. **Multi-Service HTTP Endpoints**:
    - Dedicated `/metrics` and `/healthz` endpoints on API (`:8080`), Worker (`:8081`), and Scheduler (`:8082`).
17. **Zero-Click Grafana Provisioning**:
    - Instant dashboard and Prometheus datasource provisioning on `docker compose up` with zero manual clicks.
18. **Distributed Correlated Logging**:
    - All log events in worker and scheduler paths carry correlated `job_id`, `worker_id`, `attempt_number`, and `queue`.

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
- **Go 1.27.0+**
- **Docker & Docker Compose** (optional for local full stack)
- **PostgreSQL 15+** (optional if running in demo in-memory mode)

### 2. Running Locally

```bash
# Clone the repository
git clone https://github.com/Anish1708Kumar/Pulse-Distributed-Job-Scheduling-Task-Execution-Platform.git
cd Pulse-Distributed-Job-Scheduling-Task-Execution-Platform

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

---

## 📊 Observability & Grafana Dashboard Guide

Pulse ships with a production-ready observability stack wired via Docker Compose:
- **Prometheus** (`http://localhost:9091`): Scrapes API (`:8080`), Dual Schedulers (`:8082`), and Dual Workers (`:8081`).
- **Grafana** (`http://localhost:3000`, user: `admin`, pass: `admin`): Pre-provisioned with the **Pulse Distributed Scheduler Overview** dashboard.

### 1. Key Metrics & How to Interpret Them

| Metric Category | Prometheus Metric | What It Shows & How to Interpret in Production |
| :--- | :--- | :--- |
| **Cluster Capacity** | `sum(pulse_worker_active)` | Active worker processes. Drops indicate worker node crashes or network partitions. |
| **Concurrency Load** | `sum(pulse_job_in_flight)` | Jobs currently being processed. If this approaches cluster max concurrency, workers are saturated. |
| **Throughput** | `sum(rate(pulse_job_submitted_total[1m]))` | Job ingestion velocity. Partitioned by `queue` and `created` (reveals duplicate submissions). |
| **Completion Rate** | `sum(rate(pulse_job_succeeded_total[1m]))` | Execution velocity. A drop while submission remains steady indicates processing bottlenecks. |
| **Error Rate** | `sum(rate(pulse_job_failed_total[1m]))` | Task execution failures. Spikes indicate external API outages, bad payloads, or bug regressions. |
| **Retries & DLQ** | `sum(rate(pulse_job_dead_lettered_total[1m]))` | Poison pills exhausting max retry attempts and landing in the Dead Letter table. |
| **Execution Latency** | `pulse_job_execution_duration_seconds` | Pure handler execution time (claim $\rightarrow$ finish). Shows p50, p95, and p99 percentiles. |
| **Queue Wait Time** | `pulse_job_queue_wait_duration_seconds` | Latency between submission and worker claim ($t_{\text{claim}} - t_{\text{created}}$). Spikes indicate need for horizontal worker autoscaling. |
| **End-to-End Latency** | `pulse_job_e2e_duration_seconds` | Complete turnaround time from client submission to terminal state ($t_{\text{terminal}} - t_{\text{created}}$). |
| **Queue Depth** | `pulse_queue_depth` | Backlog in Redis ready lists partitioned by queue and priority tier (`critical`, `high`, `normal`, `low`). |
| **Delayed Backlog** | `pulse_queue_delayed_depth` | Jobs waiting in the Redis sorted set for their scheduled run time. |

### 2. What the Pre-Built Dashboard Shows

1. **Top KPI Row**: Instant visual status of cluster health (Active Workers, In-Flight Jobs, Total Submitted, Total Succeeded, Total Failed, Quarantined Dead-Letters).
2. **Throughput Row**: Timeseries tracking submitted, succeeded, failed, retried, and dead-lettered rates side-by-side.
3. **Latency Percentiles Row**:
   - **Job Execution Latency (p50/p95/p99)**: Isolates slow handlers from queue delays.
   - **Queue Wait Time (p50/p95/p99)**: Tells you how long jobs sit in Redis before a worker picks them up.
   - **End-to-End Latency (p50/p95/p99)**: Overall SLA/SLO metric visible to end clients.
4. **Queue Depths by Priority Row**: Demonstrates starvation avoidance in action — shows critical jobs draining fast while lower tiers make steady, weighted progress.
5. **Worker Nodes Row**: Shows individual worker health and failover events.

### 3. Demonstrating Distributed Systems Capabilities (Live Demo)

#### Demo 1: Leader Election & Failover
In `deploy/docker-compose.yml`, two scheduler instances (`scheduler-1` and `scheduler-2`) run concurrently:
```bash
# Observe leader election in logs
docker compose -f deploy/docker-compose.yml logs -f scheduler-1 scheduler-2
# One node will state: "★ Active Dispatcher started (Leader node)"
# The other will state: "Dispatcher waiting for leader election lock..."

# Kill the leader container to test automatic failover:
docker compose -f deploy/docker-compose.yml stop scheduler-1

# Observe scheduler-2 acquire leadership within 3 seconds:
# "★ Active Dispatcher started (Leader node)"
```

#### Demo 2: Recovering an In-Flight Job After a Worker Crash

Run the recovery integration test with the bundled code:

```bash
go test -count=1 -v ./test/integration -run '^TestFullPipeline_CrashRecoveryReaper$'
```

The manual Docker walkthrough below requires a `reports` handler that honors `duration_sec`. The bundled example handler simulates work for 100 ms.
This demo proves that killing a worker mid-execution results in zero job loss:
```bash
# 1. Submit a job that takes several seconds to execute:
curl -i -X POST http://localhost:8080/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"queue":"reports","payload":{"task":"heavy_compute","duration_sec":10},"priority":20,"max_retries":3}'

# Note the returned job ID (e.g., "e81e3678-b1ad-4670-8d8d-d9b8971fce32")

# 2. Check the logs to see worker-1 claim the job and acquire the lease:
docker compose -f deploy/docker-compose.yml logs -f worker-1
# Expected output:
# {"level":"info","worker_id":"worker-1","job_id":"e81e...","message":"Worker claimed job. Starting execution."}

# 3. Mid-execution, abruptly crash worker-1 via SIGKILL:
docker kill pulse-worker-1

# 4. Observe the lease reaper on surviving worker-2 detect the expired lease and recover the job:
docker compose -f deploy/docker-compose.yml logs -f worker-2
# Expected output:
# {"level":"warn","message":"⚡ Detected orphaned job with expired lease! Initiating recovery.","job_id":"e81e..."}
# {"level":"info","message":"Orphaned job recovered and re-queued","job_id":"e81e..."}
# {"level":"info","worker_id":"worker-2","job_id":"e81e...","attempt_number":2,"message":"Worker claimed job. Starting execution."}
# {"level":"info","worker_id":"worker-2","job_id":"e81e...","attempt_number":2,"message":"Job completed successfully"}

# 5. Query the job status via REST API to verify terminal success and audit trail:
curl -s http://localhost:8080/v1/jobs/e81e3678-b1ad-4670-8d8d-d9b8971fce32 | jq .
# Notice:
# - job.status: "succeeded"
# - attempts[0]: outcome = "timed_out", worker_id = "worker-1"
# - attempts[1]: outcome = "succeeded", worker_id = "worker-2"
```

#### Demo 3: Automated Load & Chaos Verification
Run the automated chaos crash suite that submits 100 jobs at sustained rate, kills `pulse-worker-1` mid-run, and verifies 100% completion:
```bash
# Run Go chaos verification runner
go run test/load/chaos_runner.go -api http://localhost:8080 -n 100 -c 20 -chaos=true

# Or run k6 load test for p95/p99 latency assertions:
k6 run test/load/k6_load_test.js
```

#### Demo 4: Correlated Log Tracing
Every log entry carries `job_id`, `worker_id`, `attempt_number`, and `queue`:
```bash
# Trace a specific job through submission, scheduling, claim, failure, and retry:
docker compose -f deploy/docker-compose.yml logs | grep "e81e3678-b1ad-4670-8d8d-d9b8971fce32"
```

