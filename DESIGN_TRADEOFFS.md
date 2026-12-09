# LedgerFlow — Architecture & Engineering Trade-Offs

This document summarizes the key distributed-systems trade-offs behind LedgerFlow's dual-path billing and double-entry ledger engine.

---

## 1. Dual-Path Cross-Channel Double-Spend Prevention (`reserve_if_cached.lua`)

- **Problem**: Path B (`/api/v1/charges/micro`) deducts hot accounts in Redis first and persists to MySQL asynchronously in Kafka batches, while Path A (`/api/v1/charges/direct`, `/api/v1/holds`) commits synchronously against MySQL. Without coordination, Path A reading MySQL could spend funds already reserved by in-flight Path B Kafka events.
- **Design Choice**: Before committing a Path A `directCharge` or `createHold` (after all MySQL row locks, `@Version` CAS checks, and `uk_account_idempotency` inserts succeed), `LedgerCoreService` invokes `reserve_if_cached.lua`. If the hot cache key exists and has insufficient funds, Path A aborts with `InsufficientFundsException` and rolls back MySQL; if it succeeds, Redis is already debited (and restored via `TransactionSynchronization.afterCompletion(STATUS_ROLLED_BACK)` if MySQL commit fails).
- **Trade-Off**: Adds one sub-millisecond Redis round-trip to Path A debits/holds on cached accounts, in exchange for mathematical cross-path serializability without forcing Path B onto MySQL locks. In the rare cold-cache warm-up race where an evicted key is warmed concurrently with a Path A commit, `BatchLedgerConsumer` detects any DB underflow per record and isolates only that event via `BatchListenerFailedException` without dropping sibling events.

## 2. Bounded Sync Kafka Ack vs. Transactional Outbox (Path B)

- **Problem**: Persisting a MySQL Outbox row on every micro-charge would reintroduce single-row MySQL contention and collapse Path B throughput from >8,000 TPS back to DB-bound latency.
- **Design Choice**: `MicroBillingService` runs atomic `pre_deduct.lua` (storing `txNo|amount|requestHash`) and synchronously waits for Kafka `acks=all` within `sendTimeoutMs = 2000 ms`, with producer `request.timeout.ms = 1000 ms` and `delivery.timeout.ms = 1800 ms` strictly below the caller timeout. On broker failure/timeout, `rollback_deduct.lua` restores Redis and returns `503 Service Unavailable`.
- **Trade-Off**: Eliminates MySQL from the micro-billing hot path while keeping the timeout ambiguity window strictly bounded (`delivery.timeout.ms < sendTimeoutMs`). Residual edge cases (such as JVM `kill -9` between Redis Lua and Kafka ack) are caught and automatically healed by the 2-pass CAS Redis drift engine.

## 3. Strict `account_id ASC` Lock Ordering & 16-Way Sharded System Sub-Accounts

- **Problem**: Every debit/credit touches a platform counterparty account (`SYS_CLEARING_CNY` or `SYS_REVENUE_CNY`). A single global row would serialize all tenants; inconsistent flush order (`user` before `revenue` vs. `revenue` before `user`) causes InnoDB AB-BA deadlocks (Error 1213).
- **Design Choice**: Platform counterparty accounts are deterministically sharded 16 ways (`accountId % 16`, IDs `1..16` clearing, `17..32` revenue). Every multi-account transaction—both Path A CAS writes (`deposit`, `directCharge`, `captureHold`, `refund`) and Path B pessimistic batch locks (`BatchLedgerConsumer`)—updates/locks system shard IDs (`1..32`) strictly **before** user wallet IDs (`> 32`), and `executeWithCasAndIdempotency` retries the full `ConcurrencyFailureException` hierarchy.
- **Trade-Off**: Global platform revenue reporting sums across 16 rows (`O(16)`), in exchange for 16x reduction in counterparty contention and deadlock-free concurrency.

## 4. Immutable Append-Only `ledger_entries` vs. Audited `ADJUSTMENT` Compensation

- **Problem**: Financial journals must never execute `UPDATE` or `DELETE` on posted `ledger_entries`. However, out-of-band DB corruption or manual tampering can cause `accounts.available_balance` / `frozen_balance` to diverge from `SUM(CREDIT - DEBIT)`.
- **Design Choice**: `ReconciliationService` deduplicates `OPEN` anomalies per `(accountId, bucket)`. When `compensateAnomaly` runs under pessimistic row locks on both the anomaly and target account, it **recomputes live `SUM(CREDIT - DEBIT)` inside the lock** rather than trusting the detection-time snapshot, aligns `accounts` to the live journal truth, and records an audited `ADJUSTMENT` header in `ledger_transactions` without mutating historical entries.
- **Trade-Off**: Preserves 100% immutable auditability and protects legitimate transactions posted between anomaly detection and operator compensation from ever being overwritten.

## 5. Non-Transactional Paginated Two-Pass CAS Redis Drift Self-Healing

- **Problem**: Naive reconciliation that unconditionally overwrites Redis from MySQL inside a long `@Transactional` block holds HikariCP connections across Redis network RTTs and clobbers in-flight Kafka lag or concurrent live deductions.
- **Design Choice**: `runReconciliation()` executes the MySQL scan in a bounded transaction, releases the JDBC connection, and then scans `USER_WALLET` accounts in 200-row pages. Only when an identical non-zero `(redis - mysql)` diff persists across **2 consecutive runs** does it re-read MySQL and invoke `cas_sync_balance.lua` (`SET ... EX` only if Redis still equals the observed drifted value).
- **Trade-Off**: Persistent `kill -9` cache drift heals after two scheduled cycles rather than one, in exchange for zero false-positive overwrites under active Kafka lag and zero DB connection pool pinning.
