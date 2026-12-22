// Load test. Usage:
//   docker compose run --rm k6 run -e PROFILE=spike /load/webhooks.js
//
// Arrival-rate executors keep sending at the planned rate even when the gateway slows
// down, so slowness shows up as latency or dropped iterations instead of being hidden.
import http from 'k6/http';
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import exec from 'k6/execution';
import { check, sleep } from 'k6';

const GATEWAY = __ENV.GATEWAY || 'http://gateway:8080';
const ADMIN = __ENV.ADMIN || 'http://gateway:8081';
const SINK = __ENV.SINK || 'http://sink:9090';
const DESTINATIONS = Number(__ENV.DESTINATIONS || 4);
const DELAY = __ENV.DELAY || '5ms';
const AVERAGE = 350; // 30 million requests per day
const PEAK = Number(__ENV.PEAK || 3500);

const profiles = {
  average: [{ target: AVERAGE, duration: __ENV.DURATION || '30s' }],
  spike: [
    { target: AVERAGE, duration: '5s' },
    { target: PEAK, duration: '5s' },
    { target: PEAK, duration: __ENV.DURATION || '30s' },
    { target: AVERAGE, duration: '2s' },
    { target: AVERAGE, duration: '5s' },
  ],
  limit: [{ target: Number(__ENV.PEAK || 10000), duration: __ENV.DURATION || '50s' }],
};

export const options = {
  scenarios: {
    webhooks: {
      executor: 'ramping-arrival-rate',
      startRate: AVERAGE,
      timeUnit: '1s',
      preAllocatedVUs: 1000, // creating VUs during the test drops iterations
      stages: profiles[__ENV.PROFILE || 'average'],
    },
  },
  teardownTimeout: '180s',
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  thresholds: { checks: ['rate==1'], dropped_iterations: ['count==0'] },
};

const admin = {
  headers: { Authorization: `Bearer ${__ENV.ADMIN_TOKEN || 'development-admin-token'}` },
};

function accepted() {
  const line = http.get(`${ADMIN}/metrics`).body.match(/gateway_ingest_requests_total\{result="accepted"\} (\S+)/);
  return line ? Number(line[1]) : 0;
}

export function setup() {
  http.post(`${SINK}/reset`);
  const sources = [];
  for (let i = 0; i < DESTINATIONS; i++) {
    const source = http.post(`${ADMIN}/v1/sources`, JSON.stringify({ name: `load-${i}` }), admin).json();
    const res = http.post(`${ADMIN}/v1/destinations`, JSON.stringify({
      source_id: source.id, url: `${SINK}/hook?delay=${DELAY}`, max_concurrency: 128,
    }), admin);
    if (res.status !== 201) throw new Error(`setup failed: ${res.status} ${res.body}`);
    sources.push({ path: source.path, secret: source.secret });
  }
  return { sources, before: accepted(), run: Date.now() };
}

const padding = 'x'.repeat(700); // makes the body about 1 KB, like a payment event
const keys = {};

export default function ({ sources, run }) {
  const n = exec.scenario.iterationInTest;
  const { path, secret } = sources[n % sources.length];
  keys[secret] ||= encoding.b64decode(secret.replace('whsec_', ''));
  const id = `${run}-${n}`;
  const timestamp = Math.floor(Date.now() / 1000);
  const body = JSON.stringify({
    id, type: 'payment.received', created_at: new Date().toISOString(),
    data: { id: `pay_${n}`, amount: 129.9, currency: 'BRL', method: 'pix', description: padding },
  });
  const signature = crypto.hmac('sha256', keys[secret], `${id}.${timestamp}.${body}`, 'base64');
  const res = http.post(GATEWAY + path, body, {
    headers: {
      'Content-Type': 'application/json',
      'webhook-id': id, 'webhook-timestamp': `${timestamp}`, 'webhook-signature': `v1,${signature}`,
    },
  });
  check(res, { 'status is 200': (r) => r.status === 200 });
}

// Waits until every accepted event reaches the sink, which shows how long the queue takes to drain.
export function teardown({ before }) {
  const start = Date.now();
  const expected = accepted() - before;
  const atEnd = http.get(`${SINK}/stats`).json().unique;
  for (;;) {
    const { unique, total } = http.get(`${SINK}/stats`).json();
    const seconds = (Date.now() - start) / 1000;
    if (unique >= expected || seconds > 150) {
      console.log(`accepted=${expected} delivered=${unique} repeated=${total - unique} ` +
        `queued_at_end=${expected - atEnd} drained_in=${seconds.toFixed(1)}s`);
      if (unique !== expected) throw new Error('accepted and delivered events differ');
      return;
    }
    sleep(0.5);
  }
}
