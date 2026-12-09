# LedgerFlow — High-Concurrency Real-Time Billing & Distributed Double-Entry Ledger Engine

[![LedgerFlow CI](https://github.com/pingwenchao/LedgerFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/pingwenchao/LedgerFlow/actions/workflows/ci.yml)
![Java 17](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 3.4](https://img.shields.io/badge/Spring_Boot-3.4.1-6DB33F?logo=springboot&logoColor=white)
![Testcontainers](https://img.shields.io/badge/Testcontainers-58%2F58_Passing-2496ED?logo=docker&logoColor=white)
![k6 Benchmark](https://img.shields.io/badge/k6_Benchmark-8%2C601.33_TPS_%7C_P99_30.75ms-7D64FF?logo=k6&logoColor=white)

> Production-grade billing and double-entry accounting engine built with **Java 17**, **Spring Boot 3**, **MySQL 8.0**, **Redis 7 (Atomic Lua)**, **Apache Kafka (KRaft Batched Persistence)**, **Testcontainers (58 Concurrent Race & Chaos Tests)**, **`k6` 60s / 200-VU Load Benchmarking**, and **Micrometer / Prometheus / Pre-Provisioned Grafana Dashboard**.

---

## System Architecture (Dual-Path: Strong-Consistency Core + Hot-Account Micro-Billing)

```mermaid
flowchart TB
    Client["Business Services / k6 Load Generator\nMandatory Header: Idempotency-Key"] --> API["Spring Boot 3 Billing Gateway\nValidation · Idempotency · Micrometer Metrics"]

    API -->|"Path A: Strong-Consistency Core Ops\nDeposit · Pre-Auth Hold · Capture · Release · Refund"| CoreSvc["LedgerCoreService\nOptimistic Locking (@Version CAS) + uk_account_idempotency"]
    CoreSvc -->|"Atomic Account Update + Append-Only Balanced Entries"| MySQL["MySQL 8.0\nImmutable Double-Entry Ledger (BIGINT Minor Units)"]

    API -->|"Path B: High-Frequency Micro-Billing\ne.g. Per-Request / Per-Token API Metering"| HotSvc["MicroBillingService"]
    HotSvc -->|"EVALSHA pre_deduct.lua\nAtomic Idempotency + Overdraft Check"| Redis["Redis 7\nHot Account Balance Cache + Idempotency Window"]
    HotSvc -->|"Sync Broker Ack (Rollback Lua on Failure)"| Kafka["Apache Kafka (KRaft)\ntopic: ledger.micro.charges"]
    Kafka -->|"Batch Listener (up to 100 events)\nOrdered Lock: account_id ASC"| BatchConsumer["BatchLedgerConsumer\nBatched Double-Entry Persistence + Dedup"]
    BatchConsumer --> MySQL
    BatchConsumer -->|"BatchListenerFailedException\n3 Retries -> Isolated DLQ"| DLQ["Kafka DLQ\nledger.micro.charges.dlq"]

    Recon["ReconciliationService\nScheduled T+0 MySQL & Redis Drift Engine"] -->|"Verify recorded_balance == SUM(CREDIT - DEBIT)\n& 2-Pass Persistent Redis Drift Self-Healing"| MySQL
    Recon -->|"Anomaly Alerting + Audited ADJUSTMENT"| Alert["Prometheus / Grafana\nTPS · P99 · Zero-Loss Reconciliation"]
```

---

## Core Engineering Guarantees

1. **Zero Floating-Point Drift (`BIGINT` Minor Currency Units)**: Every column, DTO, Redis counter, and Kafka payload operates strictly in integer minor units (e.g., `1 CNY = 100 cents`), eliminating IEEE-754 floating-point precision loss.
2. **Immutable Append-Only Double-Entry Accounting**: `ledger_entries` rows are strictly write-once (`INSERT`-only); every `ledger_transactions` record produces balanced `DEBIT` and `CREDIT` lines satisfying `SUM(CREDIT) == SUM(DEBIT)` globally at all times.
3. **Pre-Authorization State Machine (`HOLD -> CAPTURED / RELEASED / EXPIRED`)**: Supports full capture, **partial capture with automatic surplus refund (`original - captured`) back to available balance in a 3-line balanced entry**, manual release, and scheduled auto-expiration of overdue holds.
4. **Global Strong Idempotency & 50-Thread Same-Key Safety**: Enforced via `(account_id, idempotency_key)` unique index + persisted `response_snapshot` JSON (Path A) and atomic Lua 24-hour TTL keys + DB fallback (Path B).
5. **Hot-Account Contention Offloading & Crash Consistency**:
   - `pre_deduct.lua` executes balance check, deduction, and idempotency registration atomically in sub-millisecond Redis memory; `apply_delta_if_cached.lua` applies post-commit balance deltas atomically without creating phantom 0-based cache entries after TTL eviction.
   - `MicroBillingService` synchronously awaits Kafka broker acknowledgement (`acks=all`, 2s timeout via `.get(sendTimeoutMs)`); if broker acknowledgement fails or times out, `rollback_deduct.lua` atomically restores the Redis balance and clears the idempotency key before returning `503 Service Unavailable` (safe to retry).
   - `BatchLedgerConsumer` locks affected accounts in **strict `account_id ASC` order** to mathematically eliminate MySQL circular deadlocks, deduplicates redeliveries, and isolates poison records via `BatchListenerFailedException` (committing valid prefixes first so healthy sibling events are never dropped when a poison record routes to `ledger.micro.charges.dlq` after 3 retries).
   - **16-Way System Sub-Account Sharding (`SYS_REVENUE_CNY_00..15` / `SYS_CLEARING_CNY_00..15`)**: Deterministically shards platform counterparty accounts by `accountId % 16`, eliminating single-row hot-account contention across concurrent captures, refunds, and Kafka batch flushes.
6. **T+0 Automated Reconciliation, Redis Drift Self-Healing & Audited Compensation**:
   - Continuously verifies every account's `AVAILABLE` and `FROZEN` buckets against `ledger_entries` sums plus global zero-sum balance, recording anomalies to `reconciliation_anomalies` and exposing row-locked, idempotent audited compensation (`POST /api/v1/reconciliation/{id}/compensate`).
   - **Two-Pass Persistent Redis Drift Self-Healing**: Protects against extreme `kill -9` crashes between Redis pre-deduction and Kafka publish (or post-24h-TTL replays) by detecting Redis-vs-MySQL divergence that remains frozen across 2 consecutive reconciliation runs—automatically syncing Redis to the reconciled MySQL truth and incrementing `ledger_redis_drift_repaired_total` without falsely overwriting active in-flight Kafka lag.

---

## `k6` 60-Second / 200-VU Mixed-Workload Benchmark Results (Verified on Single-Node Docker Compose)

Executed via [`scripts/k6/mixed_load_test.js`](scripts/k6/mixed_load_test.js) (`grafana/k6` across 50 pre-warmed wallets, ramping across **60 seconds up to 200 concurrent VUs** using the Bulkhead Pattern: 185 VUs high-frequency Redis Lua + **Sync Kafka Broker Ack** micro-billing with 12.5% intentional duplicate `Idempotency-Key` replays, alongside 15 VUs strong-consistency `Hold -> Partial Capture` and `Partial Refund` on MySQL 8), followed by automated post-load `T+0` reconciliation:

| Metric | Target | Measured Result | Status |
| :--- | :---: | :---: | :---: |
| **Sustained HTTP Throughput (`http_reqs`)** | >= 2,500 TPS | **8,601.33 TPS** (`653,345` reqs / 60s ramp to 200 VUs) | **3.44x Target** |
| **Micro-Charge Latency (`P50` / `P95` / `P99`, Sync Kafka Ack)** | P99 < 45 ms | **6.94 ms / 25.61 ms / 30.75 ms** (avg **12.39 ms**) | **PASS** |
| **HTTP Error Rate (`http_req_failed`)** | < 1.00% | **0.00%** (`1 / 653,345 = 0.00015%`) | **PASS** |
| **Duplicate `Idempotency-Key` Replays Absorbed** | 0 Double-Charges | **81,501 replays (`1,072.97/s`) -> 0 Duplicate Charges** | **100% Safe** |
| **Assertion Checks (`checks_succeeded`)** | >= 99.9% | **99.99%** (`734,698 / 734,699`) | **PASS** |
| **Post-Load `T+0` Reconciliation (`anomalyCount` / `netSum` / `redisDrifts`)** | `0` / `0` / `0` | **`anomalyCount = 0`, `globalLedgerNetSum = 0`, `redisDriftsRepaired = 0`** | **100% Balanced** |

---

## Double-Entry Accounting Rule Matrix

| Operation | Account Bucket Mutation | DEBIT (`-`) | CREDIT (`+`) |
| :--- | :--- | :--- | :--- |
| **1. Deposit (`DEPOSIT`)** | User Available `+X` | `SYS_CLEARING_CNY` (AVAILABLE) `-X` | `USER_WALLET` (AVAILABLE) `+X` |
| **2. Freeze (`HOLD`)** | User Available `-X`, Frozen `+X` | `USER_WALLET` (AVAILABLE) `-X` | `USER_WALLET` (FROZEN) `+X` |
| **3. Capture (`CAPTURE`, `Y <= X`)** | User Frozen `-X`, Available `+(X-Y)`, Revenue `+Y` | `USER_WALLET` (FROZEN) `-X` | `SYS_REVENUE_CNY` (AVAILABLE) `+Y`<br>`USER_WALLET` (AVAILABLE) `+(X-Y)` |
| **4. Release / Expire (`RELEASE`)** | User Frozen `-X`, Available `+X` | `USER_WALLET` (FROZEN) `-X` | `USER_WALLET` (AVAILABLE) `+X` |
| **5. Refund (`REFUND`)** | Revenue `-Z`, User Available `+Z` | `SYS_REVENUE_CNY` (AVAILABLE) `-Z` | `USER_WALLET` (AVAILABLE) `+Z` |
| **6. Micro-Charge (`MICRO_CHARGE`)** | User Available `-M`, Revenue `+M` | `USER_WALLET` (AVAILABLE) `-M` | `SYS_REVENUE_CNY` (AVAILABLE) `+M` |
| **7. Audit Repair (`ADJUSTMENT`)** | Reconcile tampered balance | Audited `ADJUSTMENT` transaction aligning recorded balance to immutable journal truth |

---

## REST API Contract

All mutating endpoints strictly require HTTP Header `Idempotency-Key: <unique-key>` (returns `400 Bad Request` if missing or blank).

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/accounts` | Open user wallet & initialize Redis balance cache |
| `GET` | `/api/v1/accounts/{accountId}` | Query real-time available & frozen account balances |
| `POST` | `/api/v1/deposits` | Strong-consistency deposit with balanced double-entry journal |
| `POST` | `/api/v1/charges/direct` | Strong-consistency direct debit with `@Version` CAS retry |
| `POST` | `/api/v1/holds` | Pre-authorization freeze (`AVAILABLE -> FROZEN`) with TTL |
| `POST` | `/api/v1/holds/{holdNo}/capture` | Settle active hold (supports partial capture & surplus refund) |
| `POST` | `/api/v1/holds/{holdNo}/release` | Release active hold back to available balance |
| `POST` | `/api/v1/refunds` | Append-only partial/full reversal against original `txNo` |
| `POST` | `/api/v1/charges/micro` | High-throughput Redis Lua pre-deduction + Kafka batched persistence |
| `POST` | `/api/v1/reconciliation/run` | Trigger immediate T+0 full-ledger reconciliation report |
| `POST` | `/api/v1/reconciliation/{id}/compensate` | Compensate detected balance anomaly with audited `ADJUSTMENT` tx |
| `GET` | `/actuator/prometheus` | Expose Micrometer / Prometheus TPS, latency, idempotency & anomaly metrics |

---

## 58 Testcontainers Multi-Threaded Integration Tests

All **58 integration tests** run against real Docker **MySQL 8.0**, **Redis 7**, and **Apache Kafka 3.8 (KRaft)** containers via `./mvnw test`:

| Test Suite | Tests | Key Verified Invariants |
| :--- | :---: | :--- |
| `DoubleEntryLedgerTest` | **12** | Deposit, Hold, full/partial Capture 3-line balance, Release, cumulative Refund guard, negative/zero rejection, global zero-sum |
| `IdempotencyIntegrationTest` | **10** | Sequential replay across all ops, **50-thread concurrent same-key race**, cross-account key isolation, missing header `400` |
| `ConcurrencyOverdraftTest` | **12** | **100-thread race on 1,000 CNY @ 50 CNY each (exact 20 succeed, 80 rejected, 0 overdraft)**, row-locked Capture-vs-Release mutex, 40-thread refund race, 60-thread hotspot stress |
| `HotAccountKafkaFlowTest` | **13** | **80-thread Redis Lua race**, cache-miss DB warm-up, post-eviction deposit safety, duplicate Kafka batch dedup, `account_id ASC` deadlock-free locking, **real async broker failure sync Lua rollback (`503`)**, **single-record poison DLQ isolation without dropping healthy siblings** |
| `ReconciliationEngineTest` | **11** | Clean T+0 recon, SQL-tampered `AVAILABLE`/`FROZEN` anomaly detection, row-locked idempotent compensation + Redis sync, **2-pass persistent Redis drift self-healing (`kill -9`)**, transient Kafka lag non-interference, expired Hold sweeper, Prometheus metrics |
| **Total** | **58** | **100% Real Containers · 0 Mocks for Storage/Queue** |

---

## Quickstart

### 1. Run Full Stack via Docker Compose

```bash
docker compose up --build -d
```

- Billing API: `http://localhost:8080`
- Health Check: `http://localhost:8080/actuator/health`
- Prometheus Metrics: `http://localhost:8080/actuator/prometheus`
- Prometheus UI: `http://localhost:9090`
- Pre-Provisioned Grafana Dashboard: `http://localhost:3001` (auto-loads **LedgerFlow — Real-Time Billing TPS, P99 & Zero-Loss Reconciliation** with Prometheus datasource configured; login `admin` / `admin` or anonymous Viewer)

### 2. Run All 58 Testcontainers Integration Tests

```bash
./mvnw -B test
```

### 3. Run 60s / 200-VU `k6` Mixed-Workload Load Test + Post-Load Reconciliation Assertion

```bash
docker run --rm --network ledgerflow_default \
  -e BASE_URL=http://app:8080 \
  -v "${PWD}/scripts/k6:/scripts:ro" \
  grafana/k6:latest run /scripts/mixed_load_test.js
```
