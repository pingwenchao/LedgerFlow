import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

/**
 * LedgerFlow Mixed-Workload High-Concurrency Benchmark (k6)
 *
 * 60-second ramping benchmark peaking at 200 concurrent VUs using the Bulkhead Pattern
 * (isolating high-frequency metering VUs from strong-consistency checkout settlement VUs
 * to prevent Little's Law head-of-line blocking):
 *  - Pre-seeds 50 wallets (MySQL + Redis) with 1,000,000.00 CNY (100,000,000 minor units) each.
 *  - Scenario A (`hot_micro_billing_ramp`, peaks at 185 VUs over 60s):
 *      * 87.5% High-frequency micro-billing (POST /api/v1/charges/micro — Redis Lua + Sync Kafka Broker Ack)
 *      * 12.5% Intentional duplicate Idempotency-Key replays (asserts idempotentReplay === true, 0 double-charges)
 *  - Scenario B (`core_preauth_and_refund_ramp`, peaks at 15 VUs over 60s):
 *      * 75% Strong-consistency Pre-Auth Hold -> Partial Capture on MySQL 8
 *      * 25% Strong-consistency Partial Refunds on MySQL 8
 *  - Post-load T+0 verification (teardown):
 *      * Drains Kafka 4-partition batch consumers into MySQL and asserts:
 *        globalBalanced === true && globalLedgerNetSum === 0 && anomalyCount === 0 && redisDriftsRepaired === 0.
 */

const BASE_URL = __ENV.BASE_URL || "http://host.docker.internal:8080";

const microLatency = new Trend("ledger_micro_charge_ms", true);
const opsMicro = new Counter("ledger_ops_micro_charge");
const opsReplay = new Counter("ledger_ops_idempotent_replay");
const opsHoldCapture = new Counter("ledger_ops_hold_capture");
const opsRefund = new Counter("ledger_ops_refund");

export const options = {
  scenarios: {
    hot_micro_billing_ramp: {
      executor: "ramping-vus",
      exec: "runMicroBilling",
      startVUs: 18,
      stages: [
        { duration: "10s", target: 72 },
        { duration: "15s", target: 185 },
        { duration: "25s", target: 185 },
        { duration: "10s", target: 0 },
      ],
      gracefulRampDown: "5s",
    },
    core_preauth_and_refund_ramp: {
      executor: "ramping-vus",
      exec: "runCorePreAuthAndRefund",
      startVUs: 2,
      stages: [
        { duration: "10s", target: 8 },
        { duration: "15s", target: 15 },
        { duration: "25s", target: 15 },
        { duration: "10s", target: 0 },
      ],
      gracefulRampDown: "5s",
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    ledger_micro_charge_ms: ["p(99)<45"],
  },
};

function uuid(tag) {
  return (
    "k6-" +
    tag +
    "-" +
    Date.now().toString(36) +
    "-" +
    __VU +
    "-" +
    __ITER +
    "-" +
    Math.random().toString(36).substring(2, 9)
  );
}

function jsonHeaders(idemKey) {
  return {
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": idemKey,
    },
  };
}

export function setup() {
  const accountIds = [];
  const seedCaptureTxNos = [];

  for (let i = 1; i <= 50; i++) {
    const accNo = `K6_BENCH_${Date.now()}_${i}`;
    const createRes = http.post(
      `${BASE_URL}/api/v1/accounts`,
      JSON.stringify({ accountNo: accNo, tenantId: "BENCH", currency: "CNY" }),
      jsonHeaders(`setup-acc-${accNo}`)
    );
    check(createRes, { "account created (201)": (r) => r.status === 201 });
    const accId = createRes.json("id");

    // Pre-fund each wallet with 100,000,000 minor units (1,000,000.00 CNY)
    const depRes = http.post(
      `${BASE_URL}/api/v1/deposits`,
      JSON.stringify({ accountId: accId, amount: 100000000, referenceId: "BENCH_SEED" }),
      jsonHeaders(`setup-dep-${accNo}`)
    );
    check(depRes, { "account funded (200)": (r) => r.status === 200 });
    accountIds.push(accId);

    const hRes = http.post(
      `${BASE_URL}/api/v1/holds`,
      JSON.stringify({ accountId: accId, amount: 5000000, ttlSeconds: 3600, referenceId: "SEED_HOLD" }),
      jsonHeaders(`setup-hold-${accNo}`)
    );
    const holdNo = hRes.json("holdNo");
    const cRes = http.post(
      `${BASE_URL}/api/v1/holds/${holdNo}/capture`,
      JSON.stringify({ captureAmount: 5000000 }),
      jsonHeaders(`setup-cap-${accNo}`)
    );
    seedCaptureTxNos.push(cRes.json("txNo"));
  }

  for (let w = 0; w < 50; w++) {
    http.post(
      `${BASE_URL}/api/v1/charges/micro`,
      JSON.stringify({
        accountId: accountIds[w % accountIds.length],
        amount: 1,
        referenceId: "WARMUP",
      }),
      jsonHeaders(`setup-warm-${Date.now()}-${w}`)
    );
  }
  sleep(1);
  return { accountIds, seedCaptureTxNos };
}

let lastMicroReplay = null;
let lastCapturedTxNo = null;

export function runMicroBilling(data) {
  const accounts = data.accountIds;
  const accountId = accounts[(__VU * 13 + __ITER) % accounts.length];

  if (lastMicroReplay !== null && __ITER % 8 === 0) {
    // 12.5% intentional duplicate Idempotency-Key replay (identical payload -> 200 idempotentReplay === true)
    const res = http.post(
      `${BASE_URL}/api/v1/charges/micro`,
      JSON.stringify({
        accountId: lastMicroReplay.accountId,
        amount: lastMicroReplay.amount,
        referenceId: lastMicroReplay.referenceId,
      }),
      jsonHeaders(lastMicroReplay.idemKey)
    );
    if (
      check(res, {
        "replay status 200": (r) => r.status === 200,
        "replay flagged idempotent": (r) => r.json("idempotentReplay") === true,
      })
    ) {
      opsReplay.add(1);
    }
    return;
  }

  const idemKey = uuid("m");
  const amount = 10;
  const referenceId = "API_TOKEN_USAGE";
  const res = http.post(
    `${BASE_URL}/api/v1/charges/micro`,
    JSON.stringify({ accountId, amount, referenceId }),
    jsonHeaders(idemKey)
  );
  microLatency.add(res.timings.duration);
  if (check(res, { "micro-charge 200": (r) => r.status === 200 })) {
    opsMicro.add(1);
    lastMicroReplay = { accountId, amount, idemKey, referenceId };
  }
}

export function runCorePreAuthAndRefund(data) {
  const accounts = data.accountIds;
  const accountId = accounts[(__VU * 7 + __ITER) % accounts.length];

  if (__ITER % 4 === 3) {
    const targetTxNo = lastCapturedTxNo || data.seedCaptureTxNos[(__VU + __ITER) % data.seedCaptureTxNos.length];
    const refRes = http.post(
      `${BASE_URL}/api/v1/refunds`,
      JSON.stringify({ originalTxNo: targetTxNo, refundAmount: 10, reason: "k6_partial_refund" }),
      jsonHeaders(uuid("r"))
    );
    if (check(refRes, { "refund 200": (r) => r.status === 200 })) {
      opsRefund.add(1);
      if (targetTxNo === lastCapturedTxNo) {
        lastCapturedTxNo = null;
      }
    }
    return;
  }

  const holdRes = http.post(
    `${BASE_URL}/api/v1/holds`,
    JSON.stringify({ accountId, amount: 200, ttlSeconds: 600, referenceId: "PREAUTH" }),
    jsonHeaders(uuid("h"))
  );
  if (check(holdRes, { "hold 200": (r) => r.status === 200 })) {
    const holdNo = holdRes.json("holdNo");
    const capRes = http.post(
      `${BASE_URL}/api/v1/holds/${holdNo}/capture`,
      JSON.stringify({ captureAmount: 150 }),
      jsonHeaders(uuid("c"))
    );
    if (check(capRes, { "capture 200": (r) => r.status === 200 })) {
      opsHoldCapture.add(1);
      lastCapturedTxNo = capRes.json("txNo");
    }
  }
}

export function teardown() {
  // Allow Kafka 4-partition batch consumers to drain all micro-charges into MySQL
  let reconRes = null;
  for (let attempt = 1; attempt <= 25; attempt++) {
    sleep(3);
    reconRes = http.post(`${BASE_URL}/api/v1/reconciliation/run`, null);
    if (
      reconRes.status === 200 &&
      reconRes.json("globalBalanced") === true &&
      reconRes.json("globalLedgerNetSum") === 0 &&
      reconRes.json("anomalyCount") === 0
    ) {
      sleep(2);
      reconRes = http.post(`${BASE_URL}/api/v1/reconciliation/run`, null);
      if (
        reconRes.status === 200 &&
        reconRes.json("globalBalanced") === true &&
        reconRes.json("globalLedgerNetSum") === 0 &&
        reconRes.json("anomalyCount") === 0 &&
        reconRes.json("redisDriftsRepaired") === 0
      ) {
        break;
      }
    }
  }
  const passed = check(reconRes, {
    "reconciliation HTTP 200": (r) => r && r.status === 200,
    "reconciliation globalBalanced === true": (r) => r && r.json("globalBalanced") === true,
    "reconciliation globalLedgerNetSum === 0": (r) => r && r.json("globalLedgerNetSum") === 0,
    "reconciliation anomalyCount === 0": (r) => r && r.json("anomalyCount") === 0,
    "reconciliation redisDriftsRepaired === 0": (r) => r && r.json("redisDriftsRepaired") === 0,
  });
  if (!passed) {
    throw new Error(`Post-load T+0 reconciliation failed: ${reconRes ? reconRes.body : "no response"}`);
  }
  console.log(`POST-LOAD RECONCILIATION VERIFIED: ${reconRes.body}`);
}
