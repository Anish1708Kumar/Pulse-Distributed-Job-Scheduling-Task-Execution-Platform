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
    ON CONFLICT (idempotency_key) DO NOTHING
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

#### Why this is superior:
1. **Single Database Roundtrip**: No multi-query latency overhead.
2. **Zero Concurrency Gap**: PostgreSQL's page-level index lock arbitrates the conflict atomically.
3. **Deterministic HTTP Response**: Returns `201 Created` if the job was inserted, or `200 OK` if deduplicated, returning the canonical job ID without errors.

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
