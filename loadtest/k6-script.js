// k6 load profile for the rate limiting middleware.
//
//   k6 run loadtest/k6-script.js
//
// Environment:
//   BASE_URL   target (default http://localhost:8080)
//   SCENARIO   throughput | overhead | failover  (default throughput)
//
// The middleware's job is to answer every request quickly, whether the answer
// is 200 or 429, so both count as successes here. A 5xx or a dropped
// connection is the only real failure.
import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const SCENARIO = __ENV.SCENARIO || 'throughput';

const limitedRate = new Rate('rate_limited');
const servedRate = new Rate('served_ok');
const decisionLatency = new Trend('decision_latency', true);

// throughput: ramp to a sustained arrival rate and hold, to find the rate the
//   middleware can actually serve.
// overhead:   a fixed, modest rate against a generous limit, so almost
//   everything is admitted and the latency reported is the added overhead
//   rather than the cost of being rejected.
// failover:   a steady rate held long enough to kill Redis mid-run and watch
//   the circuit breaker shed to the in-memory fallback.
const scenarios = {
  throughput: {
    executor: 'ramping-arrival-rate',
    startRate: 500,
    timeUnit: '1s',
    preAllocatedVUs: 200,
    maxVUs: 1500,
    stages: [
      { duration: '15s', target: 5000 },
      { duration: '45s', target: 5000 },
      { duration: '10s', target: 0 },
    ],
  },
  overhead: {
    executor: 'constant-arrival-rate',
    rate: Number(__ENV.RATE || 1000),
    timeUnit: '1s',
    duration: __ENV.DURATION || '30s',
    preAllocatedVUs: 400,
    maxVUs: 4000,
  },
  // ceiling: push past the comfortable rate until the service can no longer
  //   keep up, so the published sustained figure is a measured ceiling rather
  //   than the highest number that happened to be tried.
  ceiling: {
    executor: "ramping-arrival-rate",
    startRate: 2000,
    timeUnit: "1s",
    preAllocatedVUs: 500,
    maxVUs: 4000,
    stages: [
      { duration: "20s", target: 16000 },
      { duration: "20s", target: 16000 },
      { duration: "5s", target: 0 },
    ],
  },
  failover: {
    executor: 'constant-arrival-rate',
    rate: 1000,
    timeUnit: '1s',
    duration: '60s',
    preAllocatedVUs: 100,
    maxVUs: 800,
  },
};

export const options = {
  scenarios: { [SCENARIO]: scenarios[SCENARIO] },
  thresholds: {
    // A request must never fail outright, only be answered 200 or 429.
    http_req_failed: ['rate<0.01'],
    served_ok: ['rate>0.99'],
  },
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  // A unique-ish key per VU keeps one client from monopolising a single
  // Redis key, which would measure lock contention rather than throughput.
  const res = http.get(`${BASE_URL}/api/load`, {
    headers: { 'X-API-Key': `k6-vu-${__VU % 200}` },
  });

  const ok = res.status === 200 || res.status === 429;
  servedRate.add(ok);
  limitedRate.add(res.status === 429);
  decisionLatency.add(res.timings.duration);

  check(res, {
    'answered 200 or 429': () => ok,
    'carries rate limit headers': (r) => !!r.headers['X-Ratelimit-Limit'],
  });
}
