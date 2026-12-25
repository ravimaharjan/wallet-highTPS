// k6 load test for the wallet.
// Steady:  k6 run -e RATE=2000 -e DURATION=3m loadtest/transfers.js
// Ramp:    k6 run -e RAMP=1 loadtest/transfers.js
// Hot key: k6 run -e RATE=2000 -e HOT=2 -e HOT_SHARE=0.4 loadtest/transfers.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';  // vendor this file for offline runs

const ACCOUNTS  = parseInt(__ENV.ACCOUNTS || '100000');
const HOT       = parseInt(__ENV.HOT || '100');
const HOT_SHARE = parseFloat(__ENV.HOT_SHARE || '0.2');
const DUP_SHARE = parseFloat(__ENV.DUP_SHARE || '0.02');   // client retries: same key, same payload
const RATE      = parseInt(__ENV.RATE || '1000');
const USERS     = parseInt(__ENV.USERS || '50000');
const BASE      = __ENV.BASE || 'http://localhost:8080';
const DURATION  = __ENV.DURATION || '60s';

const accepted = new Counter('transfers_accepted');
const limited  = new Counter('transfers_rate_limited');
const e2e      = new Trend('e2e_completion_ms', true);

const stages = [];
const steps = [500, 1000, 1500, 2000, 2500, 3000];
for (const r of stages) {
    stages.push({ target: r, duration: '30s' }, { target: r, duration: '3m' });
}

export const options = {
    scenarios: {
        transfers: __ENV.RAMP ? {
            executor: 'ramping-arrival-rate', startRate: 500, timeUnit: '1s',
            preAllocatedVUs: 1000, maxVUs: 3000, stages,
        } : {
            executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s',
            duration: DURATION, preAllocatedVUs: 1000, maxVUs: 3000,
        },
        probe: {   // measures submit-to-final-status time while the load runs
            executor: 'constant-arrival-rate', exec: 'probe', rate: 5, timeUnit: '1s',
            duration: __ENV.RAMP ? stages.length* DURATION : DURATION, preAllocatedVUs: 100, maxVUs: 400,
        },
    },
    thresholds: {
        http_req_failed: ['rate<0.001'],                      // anything but 202/429
        'http_req_duration{scenario:transfers}': ['p(99)<100'],
        dropped_iterations: ['count==0'],                     // generator reached the target rate
        transfers_rate_limited: ['count==0'],                 // no 429s while measuring capacity
    },
};

http.setResponseCallback(http.expectedStatuses(202, 429));

const rnd = (lo, hi) => lo + Math.floor(Math.random() * (hi - lo + 1));

function newTransfer() {
    const from = rnd(HOT + 1, ACCOUNTS);                    // payers are regular accounts
    let to = Math.random() < HOT_SHARE ? rnd(1, HOT) : rnd(HOT + 1, ACCOUNTS);
    if (to === from) to = (to % ACCOUNTS) + 1;
    return {
        user: `u${from % USERS}`,
        body: JSON.stringify({ idempotency_key: uuidv4(), from, to, amount: rnd(1, 500) }),
    };
}

const params = (user) => ({ headers: { 'Content-Type': 'application/json', 'X-User-Id': user } });
let last = null;   // per-VU: the previous request, for simulated retries

export default function () {
    const t = (last && Math.random() < DUP_SHARE) ? last : newTransfer();
    last = t;
    const res = http.post(`${BASE}/transfers`, t.body, params(t.user));
    if (res.status === 202) accepted.add(1);
    else if (res.status === 429) limited.add(1);
    check(res, { 'accepted or limited': (r) => r.status === 202 || r.status === 429 });
}

// Measure end-to-end transfer latency under load, from submission until a
// final status is observed. Poll every 250ms; record 60s if no final status
// is observed within the timeout. Rejected submissions are not measured.
// Probe tells you how long a client waits until the transfer is really finished, including the Kafka queue, the worker's DB transaction and the credit leg. If a backlog is building behind the API, k6's normal request times stay flat but e2e_completion_ms climbs, and that is the signal.
export function probe() {
    const t = newTransfer();
    const t0 = Date.now();
    const res = http.post(`${BASE}/transfers`, t.body, params(t.user), { tags: { name: 'probe_submit' } });
    if (res.status !== 202) return;
    const id = res.json('txn_id');
    while (Date.now() - t0 < 60000) {                       // give up after 60s
        const s = http.get(`${BASE}/transfers/${id}`, { tags: { name: 'probe_status' } });
        const st = s.status === 200 ? s.json('status') : null;
        if (st === 'COMPLETED' || st === 'REJECTED' || st === 'COMPENSATED') { e2e.add(Date.now() - t0); return; }
        sleep(0.25);
    }
    e2e.add(60000);                                          // cap, so a stuck backlog still shows up
}