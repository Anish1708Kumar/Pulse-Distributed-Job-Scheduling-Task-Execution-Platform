# Pulse Architecture & Distributed Systems Design

This document details the architectural decisions, concurrency semantics, and distributed systems trade-offs engineered into **Pulse**.

---

## 1. High-Level Component Topology

```mermaid
flowchart TD
    subgraph Ingestion["Ingestion Layer"]
        C1["External Webhooks / Admin (REST API)"] -->|HTTP / JSON| API["pulse-api"]
        C2["Internal Microservices (gRPC)"] -->|gRPC / Protobuf| API
    end

    subgraph StateStorage["Durable State Layer"]
        API -->|Atomic CTE Upsert| PG[("PostgreSQL 15+\n(Jobs, Attempts, DLQ, Idempotency)")]
    end

    subgraph QueueBroker["In-Memory Broker (Phase 2)"]
        API -.->|Enqueue Ready| RZ["Redis 7+ Ready Queues\n(Priority ZSET / List)"]
        SCHED["pulse-scheduler\n(Leader-Elected)"] -.->|Delayed Timer Mover| RZ
    end

    subgraph Execution["Worker Pool (Phase 4)"]
        RZ -.->|Atomic Claim / Lease| W1["Worker Node 1"]
        RZ -.->|Atomic Claim / Lease| W2["Worker Node 2"]
        W1 -->|Log Attempts & Heartbeats| PG
        W2 -->|Log Attempts & Heartbeats| PG
    end

    subgraph Monitoring["Observability"]
        API -->|Metrics /metrics| PROM["Prometheus"]
        PROM --> GRAF["Grafana Dashboard"]
    end
```

---

## 2. Job Lifecycle & State Machine

```mermaid
stateDiagram-v2
    [*] --> Pending: run_after in future
    [*] --> Queued: run_after <= now

    Pending --> Queued: Timer Elapsed / Dispatcher
    Pending --> Cancelled: Client Cancellation

    Queued --> Running: Worker Claims Lease
    Queued --> Cancelled: Client Cancellation

    Running --> Succeeded: Completed Successfully (Terminal)
    Running --> Queued: Retryable Error (Backoff)
    Running --> Failed: Non-retryable / Retries Exhausted (No DLQ)
    Running --> DeadLettered: Retries Exhausted -> DLQ Quarantined
    Running --> Cancelled: Operator Cancelled (Worker Aborts)

    Failed --> Queued: Operator Manual Replay
    Failed --> DeadLettered: Manual Quarantine

    DeadLettered --> Queued: POST /v1/dead-letters/{id}/replay

    Cancelled --> [*]
    Succeeded --> [*]
```

### Transition Invariants
1. **Monotonic Guarding**: State transitions cannot backtrack arbitrarily. For example, a `succeeded` job can never transition back to `running` or `queued`.
2. **Pure Function Isolation**: State transition rules (`CanTransition` and `ValidateTransition`) are pure functions residing in `internal/domain/state_machine.go`, decoupled from database transactions or network protocols.
3. **Database Guarding**: Database updates enforce `WHERE id = $1 AND status = $2` to prevent lost updates or double completions.

---

## 3. Distributed Concurrency Decisions

### 3.1 Idempotency: Eliminating the Check-Then-Insert Race

In distributed systems, naive idempotency checks follow this pattern:
```
1. SELECT id FROM jobs WHERE idempotency_key = $key;
2. IF found THEN return job;
3. ELSE INSERT INTO jobs (...) VALUES (...);
```

#### The Problem:
Under high concurrency (e.g. 50 simultaneous webhook deliveries with the same idempotency key), multiple goroutines or API instances execute Step 1 concurrently before any has committed Step 3. All believe the key is new, leading to either:
- **Duplicate job executions** (if no unique constraint exists).
- **500 Internal Server Errors** due to unhandled unique constraint violations.

#### The Pulse Solution:
Pulse leverages PostgreSQL's MVCC and unique constraints using an atomic Common Table Expression (CTE):

```sql
WITH inserted AS (
    INSERT INTO jobs (
        id, queue, payload, priority, status, max_retries, attempt_count,
        run_after, cron_expr, idempotency_key, created_at, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
    ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
    RETURNING id, queue, payload, priority, status, max_retries, attempt_count,
              run_after, cron_expr, idempotency_key, created_at, updated_at
)
SELECT id, queue, payload, priority, status, max_retries, attempt_count,
       run_after, cron_expr, idempotency_key, created_at, updated_at, true AS created
FROM inserted
UNION ALL
SELECT id, queue, payload, priority, status, max_retries, attempt_count,
       run_after, cron_expr, idempotency_key, created_at, updated_at, false AS created
FROM jobs
WHERE idempotency_key = $10 AND NOT EXISTS (SELECT 1 FROM inserted);
```

The unique constraint allows at most one row per idempotency key. If a concurrent insert commits after the query takes its snapshot, PostgreSQL can detect the conflict before the fallback `SELECT` can see the row. The store retries the query once with a fresh snapshot when it returns no rows. The API returns `201 Created` for the new job and `200 OK` with the same job ID for duplicate submissions.

---

### 3.2 Handling Cancellation of Running Jobs

When a client requests cancellation of a job that is already in state `running`:
- The API transitions the job status to `cancelled` in PostgreSQL.
- Distributed workers execute tasks holding time-bound leases (renewed via heartbeats every $N$ seconds).
- Before each heartbeat renewal and before committing a task attempt as succeeded, the worker checks the job's durable status.
- Upon observing `status = 'cancelled'`, the worker terminates execution, discards the outcome, and logs a cancelled attempt.
- This design guarantees that cancellation succeeds even across network partitions between the API and the worker node.

---

### 3.3 Dual Interface: REST vs. gRPC Rationale

| Dimension | REST (Chi v5) | gRPC (Protobuf v3) |
| :--- | :--- | :--- |
| **Primary Audience** | External webhooks, developer CLI, web dashboards | Internal microservices, worker-to-scheduler communication |
| **Serialization** | JSON (human-readable, flexible) | Protobuf binary (compact, zero-copy, CPU-efficient) |
| **Transport** | HTTP/1.1 or HTTP/2 | HTTP/2 multiplexed streaming |
| **Contract** | OpenAPI / Schema documentation | Strongly typed `.proto` contracts with code generation |
| **Latency / Throughput** | ~2–5 ms latency overhead | Sub-millisecond serialization overhead |

By exposing both interfaces against the same underlying domain and storage layer, Pulse offers ergonomics for external integrations and maximum throughput for internal cluster orchestration.

---

## 4. Schema & Indexing Strategy

```sql
-- Fast polling for dispatchers: fetches highest priority ready jobs
CREATE INDEX idx_jobs_status_priority_run_after 
    ON jobs (status, priority DESC, run_after ASC);

-- Queue filtering and depth monitoring
CREATE INDEX idx_jobs_queue_status 
    ON jobs (queue, status);

-- Unique index for atomic idempotency enforcement
CREATE UNIQUE INDEX idx_jobs_idempotency_key 
    ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
```

---

## 5. Attempt & Dead Letter Auditing

- Every worker execution is logged in `job_attempts`.
- If an attempt fails, `attempt_count` increments.
- When `attempt_count >= max_retries`, the job moves to `dead_letter_jobs` with the full failure reason and original payload.
- Operators can inspect dead letters via `GET /v1/dead-letters` and trigger immediate re-queuing via `POST /v1/dead-letters/{job_id}/replay`.

---

## 6. Queue Layer, Priority Scheduling & Leader Election (Phase 2)

### 6.1 Priority Queues & Starvation Avoidance

Pulse partitions each logical queue into 4 distinct physical Redis lists:
- `pulse:ready:{queue}:critical` (Weight: 8)
- `pulse:ready:{queue}:high` (Weight: 4)
- `pulse:ready:{queue}:normal` (Weight: 2)
- `pulse:ready:{queue}:low` (Weight: 1)

#### The Starvation Problem
In pure strict-priority scheduling, workers always pop from `critical` until empty, then `high`, and so on. If high-priority jobs arrive at a rate equal to or greater than worker consumption capacity, **low-priority batch jobs are starved forever**.

#### Weighted Round-Robin (WRR) Solution
Workers maintain per-queue quotas matching the configured weights (`8 : 4 : 2 : 1`).
1. A worker inspects `critical` and decrements its quota upon popping, up to 8 times.
2. If `critical` is empty or its quota hits 0, the worker inspects `high` (up to 4 times), then `normal` (2 times), then `low` (1 time).
3. If an intermediate queue is empty, its remaining quota for that round is discarded, immediately cascading down.
4. When all quotas reach zero or all queues are empty, quotas reset to default weights.

**Mathematical Guarantee**: For every 15 jobs processed under full load, exactly 1 low-priority job is guaranteed service, bounding low-priority latency even under sustained high-priority traffic.

---

### 6.2 Atomic Delayed-to-Ready Queue Movement

Delayed jobs are held in a Redis Sorted Set (`pulse:delayed:{queue}`) scored by their target execution unix millisecond timestamp (`run_after.UnixMilli()`).

To eliminate race conditions between multiple scheduler instances or dispatcher threads, the promotion of due jobs is executed via an atomic Redis Lua script:

```lua
local delayedKey = KEYS[1]
local maxScore = ARGV[1]
local batchLimit = tonumber(ARGV[2])

local dueItems = redis.call('ZRANGEBYSCORE', delayedKey, '-inf', maxScore, 'LIMIT', 0, batchLimit)
local result = {}

for i, item in ipairs(dueItems) do
    local removed = redis.call('ZREM', delayedKey, item)
    if removed > 0 then
        table.insert(result, item)
    end
end

return result
```

Because Redis executes Lua scripts in a single thread without interleaving, this guarantees:
- **No Duplicate Enqueue**: A job can only be popped from the delayed set once across any number of concurrent dispatchers.
- **Atomic Read + Evict**: The item is evicted from the ZSET in the same execution cycle as the range query.

---

### 6.3 Stateless Cron Scheduling & Immutable History

Many scheduling platforms mutate the cron definition record in-place when it fires (e.g. updating `last_run` and `run_after`). This causes several critical problems:
- Historical attempt logs are overwritten or detached.
- Concurrent scheduler failover can double-fire or lose track of scheduled time.

**Pulse Architectural Pattern**:
1. The cron definition in PostgreSQL acts as an immutable template.
2. The cron parser (`robfig/cron/v3`) is used purely as a stateless function: `NextRun(expr, referenceTime)`.
3. On each fire, the dispatcher creates a **new, concrete child job row** in PostgreSQL with:
   - `idempotency_key = "cron:<template_id>:<scheduled_unix_sec>"`
   - `cron_expr = nil` (the child runs once and completes)
4. Thanks to the Phase 1 atomic idempotency CTE, even if two scheduler nodes fire at the same instant during a failover window, **only one child row can ever be created**.

---

### 6.4 Distributed Leader Election: Redis Leases vs. PostgreSQL Advisory Locks

| Dimension | Redis Lock with TTL (`pulse:leader:scheduler`) | PostgreSQL Advisory Lock (`pg_try_advisory_lock`) |
| :--- | :--- | :--- |
| **Failover Detection** | Driven by TTL expiration (e.g. 3s TTL, ~1s heartbeat) | Driven by TCP session termination (OS keepalive / heartbeat) |
| **Database Overhead** | Zero load on PostgreSQL | Adds persistent connection and catalog lock overhead |
| **Split-Brain Risk** | Small risk during extreme clock skew or network partition without Redlock | Zero risk (ACID catalog locks inside single PostgreSQL primary) |
| **Complexity** | Renewal ticker + atomic Lua lease verification | Connection lifecycle management |

Pulse implements **Redis Lease-based Leader Election** with:
- `SET pulse:leader:scheduler <node_id> NX PX <ttl>`
- Renewal every `ttl / 3` using Lua:
  ```lua
  if redis.call("get", KEYS[1]) == ARGV[1] then
      return redis.call("pexpire", KEYS[1], ARGV[2])
  else
      return 0
  end
  ```
- Graceful surrender (`StepDown`) using Lua `del` on shutdown.
- Automatic failover: Standby nodes poll every `ttl / 4`. When a leader crashes or network partitions, standbys acquire leadership within the remaining TTL duration.

---

## 7. Worker Pool, Leases, Heartbeats & Failure Recovery (Phase 3)

### 7.1 Decoupled Puller-Executor Pipeline

Pulse decouples queue consumption into two distinct tiers connected by an in-memory buffered channel:
1. **The Puller Goroutine**: Single-threaded coordinator interacting with Redis. Inspects queues via Weighted Round-Robin, verifies per-queue concurrency limits, and claims work via atomic pop-and-lease. Pushes claimed items to `workChan`.
2. **Executor Pool ($N$ Goroutines)**: Fixed worker goroutines consuming from `workChan`. Executes business logic handlers, runs concurrent heartbeat renewals, and executes ack/nack.

```
 [Redis Ready Lists] ---> (Puller Goroutine) ---> [Buffered workChan] ---> [Executor 1] ---> Task Handler
                                                                     ---> [Executor 2] ---> Task Handler
                                                                     ---> [Executor N] ---> Task Handler
```

**Benefits**:
- **Zero Lock Contention on Redis**: $N$ executors do not fight for Redis connections; only the puller queries Redis.
- **Natural Backpressure**: If all executors are busy, `workChan` fills up and the puller automatically blocks, preventing memory bloat.

---

### 7.2 Atomic Pop-and-Lease: Why Check-Then-Set Fails

In distributed queue systems, naively popping from a list and then calling `SETNX` introduces fatal race conditions:
1. **The Double-Claim Gap**: If two worker processes check queue items or pop concurrently, both can believe they won the claim before either sets a lease.
2. **The Phantom Dropped Job**: If a worker executes `LPOP` and immediately suffers an OOM kill or network severance before executing `SETNX`, the job is removed from the queue **and has no lease**. It is lost permanently.

#### The Pulse Solution:
Pulse executes `LPOP`, lease `SET PX`, and in-flight tracking inside a single atomic Redis Lua script:

```lua
local readyKey = KEYS[1]
local inFlightKey = KEYS[2]
local workerId = ARGV[1]
local leaseMs = tonumber(ARGV[2])

local item = redis.call('LPOP', readyKey)
if not item then
    return nil
end

local decoded = cjson.decode(item)
local jobId = decoded["id"]
local leaseKey = "pulse:lease:" .. jobId

redis.call('SET', leaseKey, workerId, 'PX', leaseMs)
redis.call('SADD', inFlightKey, jobId)

return item
```

---

### 7.3 Mid-Job Failure Detection & The Lease Reaper

When a worker executes a task, it holds a time-bound lease (`pulse:lease:{job_id}`) renewed every `LeaseTTL / 3`.

```
 Worker Active:    [========= Lease (30s) =========]
 Heartbeat (10s):         [========= Lease Renewed (30s) =========]
 Crash / SIGKILL:   X  (Heartbeats cease)
 Lease Expiry:                                                     * (Lease vanishes)
 Lease Reaper:                                                       -> Reclaims & Re-queues
```

#### The Lease Reaper Algorithm:
1. The `LeaseReaper` background daemon periodically queries all tracked in-flight job IDs (`pulse:in_flight:{queue}`).
2. For each job ID, it checks `pulse:lease:{job_id}` in Redis.
3. If the lease key has vanished, the worker died mid-job.
4. The reaper:
   - Evicts the job from `in_flight` and releases any concurrency slots.
   - Logs an execution attempt in PostgreSQL with `outcome = 'timed_out'` and `error_message = 'worker lease expired without heartbeat'`.
   - Increments `attempt_count`.
   - If `attempt_count < max_retries`, re-queues the task with exponential backoff and jitter.
   - If `attempt_count >= max_retries`, quarantines the job in `dead_letter_jobs`.

---

### 7.4 At-Least-Once Delivery vs. The Myth of "Exactly-Once"

> [!IMPORTANT]
> **Pulse explicitly guarantees AT-LEAST-ONCE delivery, NOT exactly-once.**

#### Why Exactly-Once Execution is Physically Impossible in Distributed Systems:
Consider this unavoidable failure timeline:
1. Worker claims job $J$.
2. Worker executes task: `paymentGateway.ChargeCreditCard(job.Payload)`. The charge succeeds.
3. Before the worker can call Redis to release the lease or PostgreSQL to set `status = 'succeeded'`, the worker node loses power or suffers a hardware panic.
4. The lease expires in Redis.
5. The `LeaseReaper` recovers the job and re-queues it.
6. A second worker claims job $J$ and executes it again.

Any distributed system claiming "exactly-once execution" across external network boundaries is either redefining terms or hiding failure modes.

#### How Pulse Handles This Reality:
1. **Durable Idempotency Keys**: Jobs submitted with an `idempotency_key` are deduplicated at ingestion, preventing duplicate submissions.
2. **Handler-Side Idempotency**: Job payloads carry unique IDs. Handlers are encouraged to use transactional outbox tables or deduplication checks against downstream APIs.
3. **Monotonic PostgreSQL Updates**: A late worker attempting to ack a job that was already reaped and reassigned will fail because PostgreSQL status transitions check `WHERE status = 'running'`.

---

### 7.5 Worker Health Registry & Graceful Draining (SIGTERM)

Pulse workers register in the PostgreSQL `workers` table on boot with `status = 'active'` and refresh `last_heartbeat_at` every 5 seconds.

#### Graceful Shutdown Protocol (SIGTERM):
1. **Signal Interception**: OS `SIGTERM` / `SIGINT` signals initiate `pool.Stop()`.
2. **State Transition**: Worker immediately updates its status to `WorkerStatusDraining` in PostgreSQL.
3. **Puller Halt**: The puller goroutine stops claiming work from Redis and closes `workChan`.
4. **Executor Drain**: Executor goroutines are allowed up to a configured timeout (e.g. 15s) to finish in-flight jobs and ack/nack them.
5. **Deregistration**: Upon completion, the worker marks itself `WorkerStatusDead` and terminates cleanly.

---

### 7.6 Exponential Backoff with Jitter & DLQ Routing

When a task fails (`nack`), Pulse applies exponential backoff with full jitter to avoid the **thundering herd problem**:

$$\text{delay} = \min\left(\text{MaxDelay}, \text{BaseDelay} \times 2^{\text{attempt}-1}\right) + \text{UniformRandom}(0, \text{JitterMax})$$

- If retries remain: the job is enqueued in the Redis delayed set (`pulse:delayed:{queue}`) with `score = now + delay`.
- If retries exhausted: the job transitions to `StatusDeadLettered` in PostgreSQL and is recorded in `dead_letter_jobs` with full error diagnostic context.

---

### 7.7 Per-Queue Concurrency Limiting (Noisy Neighbor Protection)

Pulse implements an atomic Redis counter (`pulse:concurrency:{queue}`) acting as a distributed semaphore:
- Before claiming from a queue, the puller tests if $\text{current} < \text{maxConcurrency}$.
- Incremented atomically inside Redis on claim.
- Decremented on `ack`, `nack`, or `reap`.
- Guarantees that batch queues (e.g. daily reports) cannot consume 100% of cluster worker threads, reserving capacity for high-priority streams.

---

## 8. Observability & Distributed Tracing (Phase 4)

Pulse is architected for transparency: every state transition, queue movement, and task execution emits both aggregated Prometheus metrics and correlated structured log traces.

```mermaid
flowchart TD
    subgraph ObservabilityMesh["Observability Mesh"]
        API["pulse-api (:8080/metrics)"]
        W1["pulse-worker-1 (:8081/metrics)"]
        W2["pulse-worker-2 (:8081/metrics)"]
        S1["pulse-scheduler-1 (:8082/metrics)"]
        S2["pulse-scheduler-2 (:8082/metrics)"]
    end

    subgraph MonitoringStack["Monitoring & Visualization Stack"]
        PROM["Prometheus 2.53+\n(:9090)"]
        GRAF["Grafana 11+\n(:3000)"]
        LOGS["Structured Zerolog Streams\n(Stdout / Correlated IDs)"]
    end

    API -->|Scrape| PROM
    W1 -->|Scrape| PROM
    W2 -->|Scrape| PROM
    S1 -->|Scrape| PROM
    S2 -->|Scrape| PROM

    PROM -->|Zero-Click Provisioning| GRAF
```

### 8.1 Metric Catalog & Collector Semantics

| Metric Name | Type | Labels | Description / Distributed Significance |
| :--- | :--- | :--- | :--- |
| `pulse_job_submitted_total` | Counter | `queue`, `created` | Throughput of incoming jobs. The `created` label (`true`/`false`) immediately tracks idempotency deduplication rate. |
| `pulse_job_succeeded_total` | Counter | `queue` | Successful task execution completions (ACK). |
| `pulse_job_failed_total` | Counter | `queue` | Task execution failures (NACK). |
| `pulse_job_retried_total` | Counter | `queue` | Jobs scheduled for retry with exponential backoff. |
| `pulse_job_dead_lettered_total` | Counter | `queue` | Poison pills quarantined after exhausting retry budgets. |
| `pulse_queue_depth` | Gauge | `queue`, `priority` | Real-time ready queue depth across priority tiers (`critical`, `high`, `normal`, `low`). |
| `pulse_queue_delayed_depth` | Gauge | `queue` | Count of jobs in the delayed sorted set awaiting execution time. |
| `pulse_job_in_flight` | Gauge | `queue` | Total tasks actively running on worker threads. |
| `pulse_worker_active` | Gauge | `worker_id` | Live status (1 = active, 0 = stopped) per worker node. |
| `pulse_job_execution_duration_seconds` | Histogram | `queue` | Pure task execution latency (claim $\rightarrow$ ack/nack). Excludes queue wait time. |
| `pulse_job_queue_wait_duration_seconds` | Histogram | `queue` | Time elapsed from submission to worker claim ($t_{\text{claim}} - t_{\text{created}}$). Measures cluster worker saturation. |
| `pulse_job_e2e_duration_seconds` | Histogram | `queue`, `outcome` | End-to-end turnaround latency from initial submission to terminal state ($t_{\text{terminal}} - t_{\text{created}}$). |

### 8.2 End-to-End Tracing with Correlated Structured Logs

Every log entry across `api`, `scheduler`, and `worker` binaries carries correlated distributed identifiers:

```json
{
  "level": "info",
  "service": "pulse-worker",
  "worker_id": "worker-1",
  "job_id": "8c40b8a1-8d26-4074-94b1-9ee1f96cb950",
  "attempt_number": 1,
  "queue": "emails",
  "priority": 8,
  "time": "2026-10-17T16:00:00.123456789Z",
  "message": "Worker claimed job. Starting execution."
}
```

#### Diagnostic Tracing in Production / Post-Mortems:
To trace any failure or transaction across distributed nodes:
```bash
# Trace a specific job across all containers
docker compose -f deploy/docker-compose.yml logs | grep "8c40b8a1-8d26-4074-94b1-9ee1f96cb950"

# Trace activity on an individual worker node
docker compose -f deploy/docker-compose.yml logs pulse-worker-1 | grep '"level":"error"'
```

### 8.3 Zero-Click Grafana Provisioning
The deployment directory contains declarative provisioning configurations:
- `deploy/grafana/provisioning/datasources/prometheus.yml`: Configures Prometheus as the default datasource on container launch.
- `deploy/grafana/provisioning/dashboards/dashboards.yml`: Automatically registers and mounts `deploy/grafana/dashboards/pulse-dashboard.json`.
- Running `docker compose up` gives an operator instant, fully populated dashboards with zero manual import steps.

---

## 9. Interview Deep-Dive: Core Trade-Offs & Design Rationale

This section provides concise, first-principles answers to common distributed systems and architectural questions asked by staff/principal engineering interviewers.

### 9.1 Why Redis for Queues vs. Postgres-Only (`SELECT ... FOR UPDATE SKIP LOCKED`)?

A common architecture interview question is: *"Postgres supports `SELECT ... FOR UPDATE SKIP LOCKED`. Why introduce Redis into the system instead of doing everything in PostgreSQL?"*

| Dimension | Postgres-Only (`SKIP LOCKED`) | Hybrid (Postgres Durable State + Redis Queues) |
| :--- | :--- | :--- |
| **Throughput & IOPS** | High write amplification. Every pop, ack, and heartbeat mutates table pages and indexes, triggering WAL writes and VACUUM churn. Bottlenecks at ~1,000–5,000 ops/sec. | In-memory queues handle 100,000+ ops/sec with sub-millisecond latencies. Redis memory handles transient ready/lease states; Postgres only stores durable state transitions. |
| **Lock Contention** | Index row-level locking under high worker concurrency causes page-level lock contention and serialization overhead in Postgres buffer pool. | Redis is single-threaded per shard; operations execute via non-blocking atomic Lua scripts with zero row lock contention. |
| **Delayed Scheduling** | Scanning index on `(run_after, status)` causes repeated index page scans and table bloat under high throughput. | Redis Sorted Sets (`ZADD`, `ZRANGEBYSCORE`) use skip lists with $O(\log N)$ insertion and efficient range queries for millisecond-precision timers. |
| **Failure Blast Radius** | High queue polling rates starve analytical queries, transactions, and REST reads of database connections and CPU. | Worker traffic is completely offloaded to Redis. If Redis restarts or drops, durable state remains preserved in PostgreSQL. |

**The Pulse Verdict**: Postgres provides **durability, audit history, and relational integrity**, while Redis provides **high-throughput, sub-millisecond transient scheduling, priority queues, and leases**. Separating persistent state from the transit queue gives the best of both worlds.

---

### 9.2 Why Distributed Leader Election is Needed & How It Fails Safely

#### Why exactly one dispatcher?
Delayed jobs and cron definitions must be promoted from timing data structures into ready queues. If multiple dispatcher instances simultaneously scan and promote jobs without coordination:
1. **Cron Duplication**: Two schedulers might both observe `now >= scheduled_time` and spawn duplicate child jobs.
2. **Database Contention**: Multiple dispatchers running batch queries overload the database with redundant polling loops.

#### How Pulse Leader Election Works:
Pulse uses a distributed lease lock implemented via Redis:
$$\text{SET}\;\texttt{pulse:leader:scheduler}\;\langle\text{node\_id}\rangle\;\text{NX}\;\text{PX}\;\langle\text{lease\_ttl}\rangle$$
- The acquiring node becomes the active Leader and launches the dispatch loop.
- A renewal goroutine refreshes the lease key every $\frac{1}{3} \times \text{TTL}$ using an atomic Lua script (`if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) end`).
- Standby replicas continuously poll on a heartbeat loop waiting for the lock to become available.

#### How It Fails Safely (Partition / Crash Semantics):
- **Leader Crash**: If the active leader terminates or crashes, lease renewal stops. Within $\text{TTL}$ (e.g. 3 seconds), the Redis key expires naturally. A standby replica immediately acquires the lock and transitions to active Leader without manual intervention.
- **Network Partition (Split-Brain Protection)**: If the leader is partitioned from Redis, its renewal calls fail. When its local lease window expires, the leader immediately revokes its own leadership status and stops dispatching, preventing split-brain dual-leader execution.
- **Postgres Advisory Lock Alternative**: Pulse can alternatively utilize Postgres advisory locks (`pg_try_advisory_lock`), which ties leadership to an active TCP connection. The trade-off: Postgres advisory locks avoid a Redis dependency for coordination, but pooler connections (like PgBouncer in transaction mode) can break session-level locks. Redis lease locks provide explicit TTL guarantees independent of connection pooling.

---

### 9.3 At-Least-Once vs. Exactly-Once Trade-Off

- **Network Reality**: In any asynchronous distributed system, network partitions and worker node crashes mid-execution make physical "exactly-once" delivery an impossible guarantee (the Two Generals' Problem).
- **At-Least-Once Guarantee**: Pulse guarantees that every submitted job will be executed **at least once** until an explicit ACK is received.
- **How Idempotency Achieves Effectively-Once Semantics**:
  1. **Ingestion Level**: Atomic PostgreSQL CTE deduplicates submissions with the same idempotency key (`ON CONFLICT DO NOTHING`).
  2. **Worker Level**: Jobs carry unique UUIDs. Worker handlers are expected to be idempotent (e.g., using SQL upserts or checking deduplication tables).
  3. **Guarded State Transitions**: If a slow worker attempts to acknowledge a job after its lease expired and was reassigned to another node, PostgreSQL rejects the update (`WHERE status = 'running'`), ensuring attempt history is strictly audited.

---

### 9.4 Priority Scheduling & Weighted Round-Robin (WRR) Anti-Starvation

A naive strict-priority system always pops the highest priority job available. Under heavy burst conditions (e.g., an influx of critical fraud alerts), low-priority background jobs (e.g., sending weekly summary digests) would starve indefinitely.

Pulse implements **Weighted Round-Robin (WRR)** across four priority tiers:
$$\text{Weights} = \begin{cases} 
\text{Critical (30)}: & 8 \\ 
\text{High (20)}: & 4 \\ 
\text{Normal (10)}: & 2 \\ 
\text{Low (0)}: & 1 
\end{cases}$$

- Each queue maintains active credit quotas in memory.
- In each round, up to 8 critical jobs are drained, then up to 4 high, 2 normal, and 1 low.
- If a higher-tier queue is empty, its remaining credit is skipped, allowing lower tiers to consume immediately without latency penalties.
- Once all quotas are exhausted or queues drained, the quotas reset to their base weights.
- **Mathematical Guarantee**: Low priority jobs are guaranteed at least $\frac{1}{8+4+2+1} = \frac{1}{15} \approx 6.7\%$ of total execution bandwidth under maximum saturation.

---

### 9.5 Horizontal Scalability: Stateless Compute Architecture

All state in Pulse is externalized into durable or distributed storage:
- **Durable State & Audit Logs**: PostgreSQL (partitioned by queue or sharded by job ID).
- **Transient State & Ready Queues**: Redis (clustered or sharded by queue name).

Because no internal state is held in Go application memory:
1. **API Instances (`pulse-api`)**: Completely stateless. Scale horizontally behind any standard Layer 7 load balancer (e.g., NGINX, Envoy, AWS ALB).
2. **Scheduler Instances (`pulse-scheduler`)**: Run $N \ge 2$ instances for high availability. One instance is elected active leader; standby replicas consume minimal CPU and take over immediately upon failure.
3. **Worker Instances (`pulse-worker`)**: Scale horizontally from 1 to 100+ nodes. Workers independently claim jobs from Redis via atomic Lua pop-and-lease scripts and enforce per-queue distributed semaphores. Adding or removing worker instances requires zero cluster rebalancing.




