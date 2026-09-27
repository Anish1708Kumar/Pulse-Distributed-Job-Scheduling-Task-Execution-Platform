-- Pulse Initial Schema Migration (Up)
-- Database: PostgreSQL 15+

-- Enable uuid-ossp or pgcrypto extension for UUID generation if needed
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- Table: jobs
-- Core job record storing durable state, scheduling metadata, retries, and idempotency key
CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    priority INT NOT NULL DEFAULT 0,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    max_retries INT NOT NULL DEFAULT 3,
    attempt_count INT NOT NULL DEFAULT 0,
    run_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cron_expr TEXT NULL,
    idempotency_key TEXT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for jobs
-- 1. Dispatching/polling composite index: status = 'queued'/'pending' sorted by priority DESC, run_after ASC
CREATE INDEX IF NOT EXISTS idx_jobs_status_priority_run_after 
    ON jobs (status, priority DESC, run_after ASC);

-- 2. Queue listing & filtering index
CREATE INDEX IF NOT EXISTS idx_jobs_queue_status 
    ON jobs (queue, status);

-- 3. Idempotency unique lookup (the UNIQUE constraint already creates an index, but explicit for clarity)
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency_key 
    ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Table: job_attempts
-- Historical audit log of every execution attempt by workers
CREATE TABLE IF NOT EXISTS job_attempts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    worker_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ NULL,
    outcome VARCHAR(50) NOT NULL,
    error_message TEXT NULL,
    attempt_number INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_job_attempts_job_id 
    ON job_attempts (job_id, attempt_number ASC);

-- Table: dead_letter_jobs
-- Dead-letter records for inspection, debugging, and manual replay
CREATE TABLE IF NOT EXISTS dead_letter_jobs (
    job_id UUID PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    reason TEXT NOT NULL,
    moved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    original_payload JSONB NOT NULL
);

-- Table: idempotency_keys
-- Dedicated idempotency ledger for fast validation and TTL cleanups
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key TEXT PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Table: workers
-- Registry of active worker nodes and their heartbeat liveness
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status VARCHAR(50) NOT NULL DEFAULT 'active'
);

CREATE INDEX IF NOT EXISTS idx_workers_status_heartbeat 
    ON workers (status, last_heartbeat_at);
