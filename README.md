# LedgerFlow — High-Concurrency Real-Time Billing & Distributed Double-Entry Ledger Engine

[![LedgerFlow CI](https://github.com/pingwenchao/LedgerFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/pingwenchao/LedgerFlow/actions/workflows/ci.yml)
![Java 17](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 3.4](https://img.shields.io/badge/Spring_Boot-3.4.1-6DB33F?logo=springboot&logoColor=white)
![Testcontainers](https://img.shields.io/badge/Testcontainers-84%2F84_Passing-2496ED?logo=docker&logoColor=white)
![k6 Benchmark](https://img.shields.io/badge/k6_Benchmark-8%2C023.39_TPS_%7C_P99_38.14ms-7D64FF?logo=k6&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

> Production-grade billing and double-entry accounting engine built with **Java 17**, **Spring Boot 3**, **MySQL 8.0**, **Redis 7 (Atomic Lua)**, **Apache Kafka (KRaft Batched Persistence)**, **Testcontainers (84 Concurrent Race, Chaos & HTTP Contract Tests)**, **`k6` 60s / 200-VU Load Benchmarking**, **Interactive OpenAPI / Swagger UI**, and **Micrometer / Prometheus / Pre-Provisioned Grafana Dashboard**.
>
> For deep-dive architecture decisions (cross-path double-spend isolation, bounded Kafka ack vs. Outbox, 16-way sharded counterparties, and CAS Redis drift repair), see [`DESIGN_TRADEOFFS.md`](DESIGN_TRADEOFFS.md).

---

## System Architecture (Dual-Path: Strong-Consistency Core + Hot-Account Micro-Billing)

```mermaid
flowchart TB
    Client["Business Services / k6 Load Generator\nMandatory Header: Idempotency-Key"] --> API["Spring Boot 3 Billing Gateway\nValidation · SHA-256 Request Fingerprint · Swagger UI · Micrometer"]

    API -->|"Path A: Strong-Consistency Core Ops\nDeposit · Direct Charge · Pre-Auth Hold · Capture · Release · Refund"| CoreSvc["LedgerCoreService\nSystem-Shard PESSIMISTIC_WRITE + User @Version CAS\nDynamic id ASC Flush + reserve_if_cached.lua"]
    CoreSvc -->|"Atomic Account Update + Append-Only Balanced Entries"| MySQL["MySQL 8.0\nImmutable Double-Entry Ledger (BIGINT Minor Units)"]

    API -->|"Path B: High-Frequency Micro-Billing\ne.g. Per-Request / Per-Token API Metering"| HotSvc["MicroBillingService"]
    HotSvc -->|"EVALSHA pre_deduct.lua ({accountId} Hash Tags)\nAtomic Idempotency (txNo|amount|hash) + Overdraft Check"| Redis["Redis 7\nCluster-Safe Balance Cache + Idempotency Window"]
    HotSvc -->|"Bounded Sync Ack\nRollback on Failure / UNCERTAIN on Timeout"| Kafka["Apache Kafka (KRaft)\ntopic: ledger.micro.charges"]
    Kafka -->|"Batch Listener (up to 100 events)\nOrdered Lock: account_id ASC"| BatchConsumer["BatchLedgerConsumer\nBatched Double-Entry Persistence + Dedup + Per-Record Isolation"]
    BatchConsumer --> MySQL
    BatchConsumer -->|"BatchListenerFailedException\n0-Retry Poison / 3-Retry Transient -> Partitioned DLQ"| DLQ["Kafka DLQ\nledger.micro.charges.dlq"]

    Recon["ReconciliationService\nDistributed Lock + REPEATABLE READ Snapshot + CAS Redis Drift Engine"] -->|"Live Recompute Compensation\n& 2-Pass CAS Redis Drift Self-Healing"| MySQL
    Recon -->|"Anomaly Alerting + Audited ADJUSTMENT"| Alert["Prometheus / Grafana\nTPS · Histogram P99 · Zero-Loss Reconciliation"]
```

---

## Core Engineering Guarantees

1. **Zero Floating-Point Drift & Overflow Safety (`BIGINT` Minor Currency Units)**: Every column, DTO, Redis counter, and Kafka payload operates strictly in integer minor units (e.g., `1 CNY = 100 cents`, bounded to `MAX_SAFE_AMOUNT = 2^53 - 1`) with `Math.addExact`/`Math.subtractExact` balance arithmetic and strict `CNY` currency validation.
2. **Immutable Append-Only Double-Entry Accounting**: `ledger_entries` rows are strictly write-once (`INSERT`-only); every `ledger_transactions` record produces balanced `DEBIT` and `CREDIT` lines satisfying `SUM(CREDIT) == SUM(DEBIT)` globally at all times. Public billing APIs strictly isolate `USER_WALLET` accounts and reject direct access to `SYSTEM_CLEARING` / `PLATFORM_REVENUE` accounts.
3. **Pre-Authorization State Machine (`HOLD -> CAPTURED / RELEASED / EXPIRED`)**: Supports bounded TTL (`1s..30d`), full capture, **partial capture with automatic surplus refund (`original - captured`) back to available balance in a 3-line balanced entry**, expiry enforcement on capture, manual release, and cursor-paginated auto-expiration of overdue holds.
4. **Strict Idempotency (`SHA-256` Fingerprinting) & Unified HTTP Error Contract**: Enforced across account opening (`POST /api/v1/accounts` with persisted `Idempotency-Key` + `request_hash`: `201` created, `200` replay, `409` mismatch), Path A transactions (`(account_id, idempotency_key)` unique index + `request_hash` including normalized `ttlSeconds` on holds + `response_snapshot`), and Path B atomic Lua `txNo|amount|requestHash` keys + DB fallback. Reusing an `Idempotency-Key` with a different amount, payload, TTL, or endpoint returns `409 IDEMPOTENCY_KEY_CONFLICT`; valid replays return the original response safely under 50-thread contention, backed by unified `GlobalExceptionHandler` error envelopes (`400`/`404`/`405`/`409`/`415`/`503`/`500`).
5. **Cross-Path Double-Spend Prevention & Hot-Account Contention Offloading**:
   - `reserve_if_cached.lua` atomically verifies and reserves cached balance right before Path A `directCharge`/`createHold` commits, mathematically preventing Path A from spending funds already deducted by in-flight Path B Kafka events (and restoring Redis on rollback).
   - **Redis Cluster Hash-Tag Co-Location & TTL Alignment**: Balance and idempotency keys share `{accountId}` hash tags (`ledger:bal:{accountId}`, `ledger:idem:{accountId}:{idemKey}`) so atomic Lua scripts execute within one cluster slot. Balance cache TTL stays `<= idempotencyTtlSeconds` (sliding refresh inside `pre_deduct.lua`), and `BatchLedgerConsumer` automatically compensates Redis via `applyDeltaIfCached` if a post-TTL replay hits an already persisted `(account_id, idempotency_key)` row; on catastrophic cold-start cache loss, Kafka consumer lag should be drained to zero before reopening Path B writes.
   - `MicroBillingService` enables Kafka `enable.idempotence=true` and awaits bounded broker acknowledgement (`acks=all`, `request.timeout.ms=1000`, `delivery.timeout.ms=1800 < sendTimeoutMs=2000`): definite broker rejections immediately run `rollback_deduct.lua` and return `503`, whereas ambiguous `TimeoutException`s preserve the Redis deduction and mark `idemKey` as `UNCERTAIN|<txNo>|<amount>|<requestHash>` so matching client retries reuse the exact same `txNo` without double-deduction.
   - `BatchLedgerConsumer` wraps deserialization in `ErrorHandlingDeserializer`, locks affected accounts in **strict `account_id ASC` order** (matching Path A's dynamic `saveAccountsInIdOrder` flush order to eliminate AB-BA deadlocks), deduplicates redeliveries, routes deterministic structurally invalid poison payloads (`NonRetryablePoisonRecordException`) with zero retries straight to `ledger.micro.charges.dlq`, and isolates transient DB/underflow failures per record via prefix commit + `BatchListenerFailedException`.
   - **16-Way System Sub-Account Sharding (`SYS_REVENUE_CNY_00..15` / `SYS_CLEARING_CNY_00..15`)**: Deterministically shards platform counterparty accounts by `accountId % 16` and acquires `PESSIMISTIC_WRITE` (`SELECT ... FOR UPDATE`) on the shard row (while keeping `@Version` CAS on user wallets), eliminating both single-row hotspot locks and shared-counterparty CAS rollback storms.
6. **Multi-Instance Safe T+0 Reconciliation, Live-Recompute Compensation & CAS Redis Drift Self-Healing**:
   - Protected across replicas by a Redis distributed lock (`ledger:recon:lock` via Lua release; manual triggers return `409 RECONCILIATION_IN_PROGRESS`), cross-node suspected-drift state in Redis Hash (`ledger:recon:suspected_drift`), and DB-level `uk_recon_open_anomaly` uniqueness per `(accountId, bucket)`.
   - `computeGlobalNetSum()` and `findDiscrepantAccounts()` run inside a single `ISOLATION_REPEATABLE_READ`, `readOnly = true` transaction for point-in-time MVCC snapshot consistency even under MySQL `READ-COMMITTED`, opening separate `REQUIRES_NEW` write transactions only when anomalies exist.
   - `POST /api/v1/reconciliation/{id}/compensate` recomputes **live `SUM(CREDIT - DEBIT)` inside the pessimistic row lock**: if `liveDiff == 0` (already self-resolved), it transitions cleanly to `RESOLVED` without creating any phantom 1-cent `ADJUSTMENT` transaction; otherwise it emits an audited `ADJUSTMENT` aligning balances to immutable journal truth without overwriting post-detection activity.
   - **Non-Transactional Paginated Two-Pass CAS Redis Drift Repair**: Runs outside MySQL transactions in 200-wallet pages and repairs persistent 2-pass drift using `cas_sync_balance.lua` (only overwriting Redis if the value still matches the observed drifted value, never clobbering live traffic).

---

## `k6` 60-Second / 200-VU Mixed-Workload Benchmark Results (Verified on Single-Node Docker Compose)

Executed via [`scripts/k6/mixed_load_test.js`](scripts/k6/mixed_load_test.js) (`grafana/k6` across 50 pre-warmed wallets, ramping across **60 seconds up to 200 concurrent VUs** using the Bulkhead Pattern: 185 VUs high-frequency Redis Lua + **Sync Kafka Broker Ack** micro-billing with 12.5% intentional duplicate `Idempotency-Key` replays, alongside 15 VUs strong-consistency `Hold -> Partial Capture` and `Partial Refund` on MySQL 8), followed by automated post-load `T+0` reconciliation:

| Metric | Target | Measured Result | Status |
| :--- | :---: | :---: | :---: |
| **Sustained HTTP Throughput (`http_reqs`)** | >= 2,500 TPS | **8,023.39 TPS** (`621,968` reqs / 60s ramp to 200 VUs) | **3.21x Target** |
| **Micro-Charge Latency (`P50` / `P95` / `P99`, Sync Kafka Ack)** | P99 < 45 ms | **7.82 ms / 28.61 ms / 38.14 ms** (avg **13.00 ms**) | **PASS** |
| **HTTP Error Rate (`http_req_failed`)** | < 1.00% | **0.00%** (`1 / 621,968 = 0.00016%`) | **PASS** |
| **Duplicate `Idempotency-Key` Replays Absorbed** | 0 Double-Charges | **77,581 replays (`1,000.79/s`) -> 0 Duplicate Charges** | **100% Safe** |
| **Assertion Checks (`checks_succeeded`)** | >= 99.9% | **99.99%** (`699,401 / 699,402`) | **PASS** |
| **Post-Load `T+0` Reconciliation (`anomalyCount` / `netSum` / `redisDrifts`)** | `0` / `0` / `0` | **`anomalyCount = 0`, `globalLedgerNetSum = 0`, `redisDriftsRepaired = 0`** | **100% Balanced** |

---

## Double-Entry Accounting Rule Matrix

| Operation | Account Bucket Mutation | DEBIT (`-`) | CREDIT (`+`) |
| :--- | :--- | :--- | :--- |
| **1. Deposit (`DEPOSIT`)** | User Available `+X` | `SYS_CLEARING_CNY_xx` (AVAILABLE) `-X` | `USER_WALLET` (AVAILABLE) `+X` |
| **2. Direct Charge (`CAPTURE`)** | User Available `-X`, Revenue `+X` | `USER_WALLET` (AVAILABLE) `-X` | `SYS_REVENUE_CNY_xx` (AVAILABLE) `+X` |
| **3. Freeze (`HOLD`)** | User Available `-X`, Frozen `+X` | `USER_WALLET` (AVAILABLE) `-X` | `USER_WALLET` (FROZEN) `+X` |
| **4. Capture (`CAPTURE`, `Y <= X`)** | User Frozen `-X`, Available `+(X-Y)`, Revenue `+Y` | `USER_WALLET` (FROZEN) `-X` | `SYS_REVENUE_CNY_xx` (AVAILABLE) `+Y`<br>`USER_WALLET` (AVAILABLE) `+(X-Y)` |
| **5. Release / Expire (`RELEASE`)** | User Frozen `-X`, Available `+X` | `USER_WALLET` (FROZEN) `-X` | `USER_WALLET` (AVAILABLE) `+X` |
| **6. Refund (`REFUND`)** | Revenue `-Z`, User Available `+Z` | `SYS_REVENUE_CNY_xx` (AVAILABLE) `-Z` | `USER_WALLET` (AVAILABLE) `+Z` |
| **7. Micro-Charge (`MICRO_CHARGE`)** | User Available `-M`, Revenue `+M` | `USER_WALLET` (AVAILABLE) `-M` | `SYS_REVENUE_CNY_xx` (AVAILABLE) `+M` |
| **8. Audit Repair (`ADJUSTMENT`)** | Reconcile tampered balance | Audited `ADJUSTMENT` transaction aligning recorded balance to live immutable journal truth |

---

## REST API Contract

All billing write endpoints strictly require HTTP Header `Idempotency-Key: <unique-key>` (returns `400 Bad Request` if missing or blank; returns `409 IDEMPOTENCY_KEY_CONFLICT` if reused with a different amount, payload, or endpoint). Note: `POST /api/v1/reconciliation/run` is an inherently idempotent operational trigger (deduplicating `OPEN` anomalies per account & bucket) and does not require `Idempotency-Key`.

Interactive Swagger UI is served at **`http://localhost:8080/swagger-ui.html`** (OpenAPI JSON at `/v3/api-docs`).

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/v1/accounts` | Open `CNY` user wallet with persisted `Idempotency-Key` + SHA-256 `request_hash` (`201` created, `200` replay, `409` mismatch) & initialize Redis balance cache |
| `GET` | `/api/v1/accounts/{accountId}` | Query real-time available & frozen account balances |
| `POST` | `/api/v1/deposits` | Strong-consistency deposit with balanced double-entry journal |
| `POST` | `/api/v1/charges/direct` | Strong-consistency direct debit with `@Version` CAS + cross-path Redis reservation |
| `POST` | `/api/v1/holds` | Pre-authorization freeze (`AVAILABLE -> FROZEN`) with bounded TTL (`1s..30d`) |
| `POST` | `/api/v1/holds/{holdNo}/capture` | Settle active, unexpired hold (supports partial capture & surplus refund) |
| `POST` | `/api/v1/holds/{holdNo}/release` | Release active hold back to available balance |
| `POST` | `/api/v1/refunds` | Append-only partial/full reversal against original `txNo` |
| `POST` | `/api/v1/charges/micro` | High-throughput Redis Lua pre-deduction + bounded sync Kafka batched persistence |
| `POST` | `/api/v1/reconciliation/run` | Trigger immediate T+0 MySQL reconciliation & paginated CAS Redis drift repair |
| `POST` | `/api/v1/reconciliation/{id}/compensate` | Compensate anomaly via live journal recompute + audited `ADJUSTMENT` tx |
| `GET` | `/swagger-ui.html` | Interactive OpenAPI 3 / Swagger UI documentation |
| `GET` | `/actuator/prometheus` | Expose Micrometer / Prometheus TPS, histogram latency, idempotency & anomaly metrics |

---

## 84 Testcontainers Multi-Threaded Integration Tests

All **84 integration tests** run against real Docker **MySQL 8.0**, **Redis 7**, and **Apache Kafka 3.8 (KRaft)** containers via `./mvnw test`:

| Test Suite | Tests | Key Verified Invariants |
| :--- | :---: | :--- |
| `DoubleEntryLedgerTest` | **16** | Deposit, Hold, full/partial Capture 3-line balance, Release, cumulative Refund guard, negative/zero rejection, global zero-sum, system account isolation, currency & cross-tenant conflict guard, expired hold capture rejection, TTL bounds |
| `IdempotencyIntegrationTest` | **14** | Sequential replay across all ops, **50-thread concurrent same-key race**, cross-account key isolation, missing header `400`, **SHA-256 payload mismatch (including Hold TTL mismatch) & cross-endpoint reuse `409 Conflict`** (Path A & Path B), Path B original amount replay |
| `ConcurrencyOverdraftTest` | **12** | **100-thread race on 1,000 CNY @ 50 CNY each (exact 20 succeed, 80 rejected, 0 overdraft)**, row-locked Capture-vs-Release mutex, 40-thread refund race, 60-thread hotspot stress |
| `HotAccountKafkaFlowTest` | **18** | **80-thread Redis Lua race**, **cross-path Path A + Path B zero double-spend** (both in-flight & 40-thread concurrent race), cache-miss DB warm-up, post-eviction deposit safety, duplicate Kafka batch dedup, `account_id ASC` deadlock-free locking, **definite broker failure sync Lua rollback (`503`)**, **ambiguous Kafka timeout `UNCERTAIN` state machine + safe retry recovery**, **post-TTL re-deduction Redis compensation & `{accountId}` cluster hash tags**, **deterministic single-batch poison (zero-retry DLQ) & DB-underflow DLQ isolation without dropping healthy siblings** |
| `ReconciliationEngineTest` | **16** | Clean T+0 recon (`REPEATABLE READ` snapshot), SQL-tampered `AVAILABLE`/`FROZEN` anomaly detection, **live recompute compensation preserving post-detection deposits**, **`liveDiff == 0` clean `RESOLVED` transition without fake 1-cent adjustment**, **multi-instance Redis distributed lock (`409 RECONCILIATION_IN_PROGRESS`) & DB-level `uk_recon_open_anomaly` uniqueness**, row-locked idempotent compensation + Redis sync, **2-pass CAS Redis drift self-healing (`kill -9`)** without clobbering concurrent traffic, transient Kafka lag non-interference, expired Hold sweeper, Prometheus metrics |
| `HttpApiContractTest` | **8** | End-to-end `TestRestTemplate` contract tests: malformed JSON `400`, invalid currency & `@Max`/`@Size` validation `400`, Path A/B idempotency `409`, **`POST /api/v1/accounts` true `Idempotency-Key` (`201` -> `200` replay -> `409` mismatch)**, **complete `GlobalExceptionHandler` envelopes (`400` type mismatch, `404`, `405`, `415`)**, system account `409`, Path B original-amount replay, live `/v3/api-docs` & `/swagger-ui/index.html` `200` |
| **Total** | **84** | **100% Real Containers · 0 Mocks for Storage/Queue** |

---

## Quickstart

### 1. Run Full Stack via Docker Compose

```bash
docker compose up --build -d
```

- Billing API: `http://localhost:8080`
- Interactive Swagger UI: `http://localhost:8080/swagger-ui.html`
- Health Check: `http://localhost:8080/actuator/health`
- Prometheus Metrics: `http://localhost:8080/actuator/prometheus`
- Prometheus UI: `http://localhost:9090`
- Pre-Provisioned Grafana Dashboard: `http://localhost:3001` (auto-loads **LedgerFlow — Real-Time Billing TPS, P99 & Zero-Loss Reconciliation** with Prometheus datasource configured; login `admin` / `admin` or anonymous Viewer)

### 2. Run All 84 Testcontainers Integration Tests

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
