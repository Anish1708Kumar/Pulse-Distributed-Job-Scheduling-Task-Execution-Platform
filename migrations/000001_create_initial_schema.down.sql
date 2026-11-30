-- Pulse Initial Schema Migration (Down)

DROP TABLE IF EXISTS workers;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS dead_letter_jobs;
DROP TABLE IF EXISTS job_attempts;
DROP TABLE IF EXISTS jobs;
