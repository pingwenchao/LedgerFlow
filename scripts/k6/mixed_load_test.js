import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

/**
 * LedgerFlow Mixed Workload High-Concurrency Benchmark (k6)
 *
 * Models two concurrent production client pools hitting LedgerFlow simultaneously
 * (preventing Little's Law head-of-line blocking between checkout fsyncs and API metering):
 *  - Scenario A (`hot_micro_billing`, 80 VUs): High-frequency API micro-charges (Redis Lua + Kafka)
 *    with ~12% intentional duplicate Idempotency-Key replays.
 *  - Scenario B (`core_preauth_and_refund`, 15 VUs): Strong-consistency Pre-Auth Hold -> Partial Capture
 *    and Partial Refunds directly on MySQL 8 double-entry ledger.
 *
 * Post-load verification (teardown):
 *  - Drains Kafka 4-partition batch consumers into MySQL and asserts T+0 reconciliation:
 *    globalBalanced === true && globalLedgerNetSum === 0 && anomalyCount === 0!
 */

const BASE_URL = __ENV.BASE_URL || "http://host.docker.internal:8080";
const DURATION = __ENV.DURATION || "20s";
const MICRO_VUS = Number(__ENV.MICRO_VUS || 80);
const CORE_VUS = Number(__ENV.CORE_VUS || 15);

const microLatency = new Trend("ledger_micro_charge_ms", true);
const idempotentReplays = new Counter("ledger_idempotent_replays");
const successfulOps = new Counter("ledger_successful_ops");

export const options = {
  scenarios: {
    hot_micro_billing: {
      executor: "constant-vus",
      exec: "runMicroBilling",
      vus: MICRO_VUS,
      duration: DURATION,
      gracefulStop: "3s",
    },
    core_preauth_and_refund: {
      executor: "constant-vus",
      exec: "runCorePreAuth",
      vus: CORE_VUS,
      duration: DURATION,
      gracefulStop: "5s",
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
  }

  for (let w = 0; w < 40; w++) {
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
  return { accountIds };
}

let lastMicroReplay = null;

export function runMicroBilling(data) {
  const accounts = data.accountIds;
  const accountId = accounts[(__VU + __ITER) % accounts.length];

  if (lastMicroReplay !== null && __ITER % 8 === 0) {
    // Intentional duplicate Idempotency-Key replay (~12.5% of micro traffic)
    const res = http.post(
      `${BASE_URL}/api/v1/charges/micro`,
      JSON.stringify({
        accountId: lastMicroReplay.accountId,
        amount: lastMicroReplay.amount,
        referenceId: "K6_REPLAY",
      }),
      jsonHeaders(lastMicroReplay.idemKey)
    );
    if (
      check(res, {
        "replay status 200": (r) => r.status === 200,
        "replay flagged idempotent": (r) => r.json("idempotentReplay") === true,
      })
    ) {
      idempotentReplays.add(1);
    }
    return;
  }

  const idemKey = uuid("m");
  const amount = 10;
  const res = http.post(
    `${BASE_URL}/api/v1/charges/micro`,
    JSON.stringify({ accountId, amount, referenceId: "API_TOKEN_USAGE" }),
    jsonHeaders(idemKey)
  );
  microLatency.add(res.timings.duration);
  if (check(res, { "micro-charge 200": (r) => r.status === 200 })) {
    successfulOps.add(1);
    lastMicroReplay = { accountId, amount, idemKey };
  }
}

export function runCorePreAuth(data) {
  const accounts = data.accountIds;
  const accountId = accounts[(__VU * 7 + __ITER) % accounts.length];

  const holdRes = http.post(
    `${BASE_URL}/api/v1/holds`,
    JSON.stringify({ accountId, amount: 200, ttlSeconds: 600, referenceId: "PREAUTH" }),
    jsonHeaders(uuid("h"))
  );
  if (holdRes.status === 200) {
    const holdNo = holdRes.json("holdNo");
    const capRes = http.post(
      `${BASE_URL}/api/v1/holds/${holdNo}/capture`,
      JSON.stringify({ captureAmount: 150 }),
      jsonHeaders(uuid("c"))
    );
    if (check(capRes, { "capture 200": (r) => r.status === 200 })) {
      successfulOps.add(1);
      if (__ITER % 3 === 0) {
        const txNo = capRes.json("txNo");
        const refRes = http.post(
          `${BASE_URL}/api/v1/refunds`,
          JSON.stringify({ originalTxNo: txNo, refundAmount: 50, reason: "k6_partial_refund" }),
          jsonHeaders(uuid("r"))
        );
        if (check(refRes, { "refund 200": (r) => r.status === 200 })) {
          successfulOps.add(1);
        }
      }
    }
  }
}

export function teardown() {
  // Allow Kafka 4-partition batch consumers to finish draining micro-charges into MySQL
  let reconRes = null;
  for (let attempt = 1; attempt <= 12; attempt++) {
    sleep(3);
    reconRes = http.post(`${BASE_URL}/api/v1/reconciliation/run`, null);
    if (
      reconRes.status === 200 &&
      reconRes.json("globalBalanced") === true &&
      reconRes.json("globalLedgerNetSum") === 0 &&
      reconRes.json("anomalyCount") === 0
    ) {
      break;
    }
  }
  const passed = check(reconRes, {
    "reconciliation HTTP 200": (r) => r && r.status === 200,
    "reconciliation globalBalanced === true": (r) => r && r.json("globalBalanced") === true,
    "reconciliation globalLedgerNetSum === 0": (r) => r && r.json("globalLedgerNetSum") === 0,
    "reconciliation anomalyCount === 0": (r) => r && r.json("anomalyCount") === 0,
  });
  if (!passed) {
    throw new Error(`Post-load T+0 reconciliation failed: ${reconRes ? reconRes.body : "no response"}`);
  }
  console.log(`POST-LOAD RECONCILIATION VERIFIED: ${reconRes.body}`);
}
