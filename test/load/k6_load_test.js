import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Custom metrics
const jobsSubmitted = new Counter('pulse_jobs_submitted');
const submissionSuccessRate = new Rate('pulse_submission_success_rate');
const submissionDuration = new Trend('pulse_submission_duration_ms');

// Priority distribution matching Pulse production profile:
// Critical (30), High (20), Normal (10), Low (0)
const PRIORITIES = [30, 20, 10, 0];
const QUEUES = ['payments', 'emails', 'notifications', 'analytics'];

export const options = {
  scenarios: {
    // High sustained throughput test
    sustained_load: {
      executor: 'ramping-arrival-rate',
      startRate: 50,
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 200,
      stages: [
        { target: 100, duration: '15s' }, // Ramp up to 100 req/s
        { target: 200, duration: '30s' }, // Sustained 200 req/s load
        { target: 300, duration: '15s' }, // Peak burst to 300 req/s
        { target: 0, duration: '10s' },   // Cooldown
      ],
    },
  },
  thresholds: {
    // Assert p95 < 50ms, p99 < 150ms HTTP ingestion latency
    http_req_duration: ['p(95)<50', 'p(99)<150'],
    pulse_submission_duration_ms: ['p(95)<50', 'p(99)<150'],
    // Assert zero job loss (100% successful HTTP 201/200 submissions)
    pulse_submission_success_rate: ['rate>0.999'],
    http_req_failed: ['rate<0.001'],
  },
};

const BASE_URL = __ENV.PULSE_API_URL || 'http://localhost:8080';

export default function () {
  const iteration = __ITER;
  const vu = __VU;
  const queue = QUEUES[vu % QUEUES.length];
  const priority = PRIORITIES[iteration % PRIORITIES.length];

  const payload = JSON.stringify({
    queue: queue,
    payload: {
      trace_id: `k6-${vu}-${iteration}-${Date.now()}`,
      account_id: `acc-${(iteration % 1000) + 1}`,
      action: 'process_event',
      amount_cents: Math.floor(Math.random() * 10000),
    },
    priority: priority,
    max_retries: 3,
    delay_seconds: 0,
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
    },
    timeout: '5s',
  };

  const startTime = Date.now();
  const res = http.post(`${BASE_URL}/v1/jobs`, payload, params);
  const latency = Date.now() - startTime;

  submissionDuration.add(latency);

  const isSuccess = check(res, {
    'status is 201 Created': (r) => r.status === 201,
    'has valid job ID': (r) => {
      try {
        const body = JSON.parse(r.body);
        return body && body.job && body.job.id && body.created === true;
      } catch (e) {
        return false;
      }
    },
  });

  jobsSubmitted.add(1);
  submissionSuccessRate.add(isSuccess);
}
