// Benchmark: bids at a fixed rate, while browsers watch.
//
//   k6 run k6/bids.js
//   k6 run -e RATE=3000 -e DURATION=60s -e AUCTIONS=200 k6/bids.js
//
// The rate does not depend on the answers (open model), so a slow server shows up as latency and
// dropped iterations instead of a lower load.
import { check, sleep } from 'k6';
import exec from 'k6/execution';
import ws from 'k6/ws';
import { Counter, Rate, Trend } from 'k6/metrics';
import { BASE, send } from './lib.js';

const RATE = Number(__ENV.RATE || 1000);
const DURATION = __ENV.DURATION || '30s';
const AUCTIONS = Number(__ENV.AUCTIONS || 100);
const VIEWERS = Number(__ENV.VIEWERS || 20);
const TRACE = Number(__ENV.TRACE || 0.01);
const SECONDS = parseInt(DURATION, 10) * (DURATION.endsWith('m') ? 60 : 1);
const STEP = 100;

const latency = new Trend('bid_latency', true);
const accepted = new Rate('bids_accepted');
const lost = new Rate('bids_without_answer');
const seen = new Counter('changes_seen_by_viewers');

const scenarios = {
  bids: {
    executor: 'constant-arrival-rate', exec: 'bid', rate: RATE, timeUnit: '1s', duration: DURATION,
    preAllocatedVUs: Math.max(50, Math.ceil(RATE / 20)), maxVUs: 1000,
  },
};
if (VIEWERS > 0) {
  scenarios.viewers = { executor: 'per-vu-iterations', exec: 'view', vus: VIEWERS, iterations: 1, maxDuration: `${SECONDS + 10}s` };
}

export const options = {
  scenarios,
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    bid_latency: ['p(95)<50', 'p(99)<150'],
    bids_without_answer: ['rate<0.001'],
    dropped_iterations: [`count<${Math.ceil(RATE * SECONDS * 0.01)}`],
  },
};

export function setup() {
  const ids = [];
  for (let i = 1; i <= AUCTIONS; i++) {
    const r = send('/api/auctions', 'create', {
      seller: 'k6-seller', title: `Benchmark lot ${i}`, category: 'other',
      start_price: 1000, min_increment: STEP, duration_secs: SECONDS + 60,
    }, 0);
    if (r.status !== 201) throw new Error(`cannot create an auction: ${r.status} ${r.body}`);
    ids.push(r.json('id'));
  }
  return { ids };
}

export function bid({ ids }) {
  // Bids go round the auctions, each a step higher, so that nearly all are accepted: accepting is
  // the expensive case, as it is told to every viewer. Bids that overtake each other are refused.
  const n = exec.scenario.iterationInTest;
  const id = ids[n % ids.length];
  const amount = 1000 + STEP * Math.floor(n / ids.length);
  const r = send(`/api/auctions/${id}/bids`, 'bid', { bidder: `k6-${__VU}`, amount }, TRACE);
  latency.add(r.timings.duration);
  accepted.add(r.status === 201);
  lost.add(r.status !== 201 && r.status !== 409);
  check(r, { 'accepted or outbid': (x) => x.status === 201 || x.status === 409 });
}

export function view() {
  ws.connect(`${BASE.replace('http', 'ws')}/ws`, null, (socket) => {
    socket.on('message', (m) => {
      const message = JSON.parse(m);
      if (message.events) seen.add(message.events.length);
    });
    socket.setTimeout(() => socket.close(), SECONDS * 1000);
  });
}

export function teardown() {
  sleep(1);
}
