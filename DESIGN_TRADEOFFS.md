# LedgerFlow — Architecture & Engineering Trade-Offs

This document summarizes the key distributed-systems trade-offs behind LedgerFlow's dual-path billing and double-entry ledger engine.

---

## 1. Dual-Path Cross-Channel Double-Spend Prevention (`reserve_if_cached.lua`)

- **Problem**: Path B (`/api/v1/charges/micro`) deducts hot accounts in Redis first and persists to MySQL asynchronously in Kafka batches, while Path A (`/api/v1/charges/direct`, `/api/v1/holds`) commits synchronously against MySQL. Without coordination, Path A reading MySQL could spend funds already reserved by in-flight Path B Kafka events.
- **Design Choice**: Before committing a Path A `directCharge` or `createHold` (after all MySQL row locks, `@Version` CAS checks, and `uk_account_idempotency` inserts succeed), `LedgerCoreService` invokes `reserve_if_cached.lua`. If the hot cache key exists and has insufficient funds, Path A aborts with `InsufficientFundsException` and rolls back MySQL; if it succeeds, Redis is already debited (and restored via `TransactionSynchronization.afterCompletion(STATUS_ROLLED_BACK)` if MySQL commit fails).
- **Redis Cluster Slot Co-Location & TTL Alignment**: Balance and idempotency keys use Redis Cluster `{accountId}` hash tags (`ledger:bal:{accountId}`, `ledger:idem:{accountId}:{idemKey}`) so atomic multi-key Lua scripts execute in a single hash slot. Balance cache TTL is aligned to `<= idempotencyTtlSeconds` (default 24h) and refreshed slidingly inside `pre_deduct.lua` so hot keys never expire mid-Kafka-flight; if a client retries after 24h TTL expiry while balance is still warm, `BatchLedgerConsumer` detects the distinct `txNo` against the existing DB `(account_id, idempotency_key)` row and automatically rolls back the duplicate Redis pre-deduction.
- **Cold-Start Failover Operational Note**: In production, Redis must run with AOF persistence enabled (`appendonly yes`, `appendfsync everysec`). After a catastrophic full Redis data loss, operators must drain Kafka `ledger.micro.charges` consumer lag to zero before reopening Path B traffic so cold-cache warming always reads the fully settled MySQL balance.
- **Trade-Off**: Adds one sub-millisecond Redis round-trip to Path A debits/holds on cached accounts, in exchange for mathematical cross-path serializability without forcing Path B onto MySQL locks. In the rare cold-cache warm-up race where an evicted key is warmed concurrently with a Path A commit, `BatchLedgerConsumer` detects any DB underflow per record and isolates only that event via `BatchListenerFailedException` without dropping sibling events.

## 2. Bounded Sync Kafka Ack & Timeout Ambiguity State Machine vs. Transactional Outbox (Path B)

- **Problem**: Persisting a MySQL Outbox row on every micro-charge would reintroduce single-row MySQL contention and collapse Path B throughput from >8,000 TPS back to DB-bound latency. Conversely, blindly rolling back Redis on a Kafka *timeout* risks double-spend if the broker actually committed the message after the client timed out.
- **Design Choice**: `MicroBillingService` runs atomic `pre_deduct.lua` (storing `txNo|amount|requestHash`) and synchronously awaits Kafka `acks=all` with `enable.idempotence=true` and `delivery.timeout.ms=1800 < sendTimeoutMs=2000`.
  - **Definite failure** (non-timeout errors such as serialization or broker rejection): immediately executes `rollback_deduct.lua` (restoring Redis balance and clearing `idemKey`) and returns `503 Service Unavailable`.
  - **Ambiguous timeout** (`TimeoutException`): preserves the Redis deduction, marks `idemKey` as `UNCERTAIN|<txNo>|<amount>|<requestHash>`, and returns `503`. When the client retries with the same `Idempotency-Key` and matching payload, `MicroBillingService` re-publishes the exact same `txNo` to Kafka (`BatchLedgerConsumer` deduplicates by `(account_id, idempotency_key)` if attempt 1 landed) and promotes `idemKey` upon ack with zero double-deduction. If the client never retries and the broker dropped the message, 2-pass CAS Redis drift reconciliation repairs Redis automatically.
  - **Deterministic Poison Isolation**: Structurally invalid records (`amount <= 0`, missing IDs) throw `BatchListenerFailedException` wrapping `NonRetryablePoisonRecordException`, registered as non-retryable on `DefaultErrorHandler` so poison records route directly to `ledger.micro.charges.dlq` without wasting retries blocking the partition.
- **Trade-Off**: Eliminates MySQL from the micro-billing hot path while closing the timeout double-spend hazard without requiring a synchronous DB outbox table.

## 3. Dynamic `account_id ASC` Ordering & 16-Way Sharded Pessimistic Locks on System Counterparties

- **Problem**: Every debit/credit touches a platform counterparty account (`SYS_CLEARING_CNY` or `SYS_REVENUE_CNY`). A single global row would serialize all tenants; optimistic `@Version` CAS on shared system rows triggers unnecessary transaction rollback storms under multi-tenant bursts; inconsistent flush order causes InnoDB AB-BA deadlocks (Error 1213).
- **Why Blind SQL Increment Is Rejected**: Replacing entity updates with `UPDATE accounts SET available_balance = available_balance + ?` would skip reading the exact post-mutation balance, violating `ledger_entries.balance_after BIGINT NOT NULL` auditability where every journal line records the exact running balance after that entry.
- **Design Choice**: Platform counterparty accounts are deterministically sharded 16 ways (`accountId % 16`, IDs `1..16` clearing, `17..32` revenue). Path A (`deposit`, `directCharge`, `captureHold`, `refund`) acquires a `PESSIMISTIC_WRITE` (`SELECT ... FOR UPDATE`) lock on the 1/16 system shard account (serializing concurrent shard writers cleanly in InnoDB with exact `balance_after` and zero CAS rollback storms) while keeping `@Version` optimistic CAS on user wallets, and flushes account pairs dynamically in strict `account_id ASC` order (`saveAccountsInIdOrder`), matching `BatchLedgerConsumer`'s `findAllByIdsForUpdateOrdered`.
- **Trade-Off**: Global platform revenue reporting sums across 16 rows (`O(16)`), in exchange for 16x reduction in counterparty contention, zero CAS rollback storms on shared system rows, exact `balance_after` journal auditability, and deadlock-free concurrency.

## 4. Immutable Append-Only `ledger_entries` vs. Audited `ADJUSTMENT` Compensation

- **Problem**: Financial journals must never execute `UPDATE` or `DELETE` on posted `ledger_entries`. However, out-of-band DB corruption or manual tampering can cause `accounts.available_balance` / `frozen_balance` to diverge from `SUM(CREDIT - DEBIT)`.
- **Design Choice**: `ReconciliationService` deduplicates `OPEN` anomalies per `(accountId, bucket)` backed by a MySQL 8 stored generated unique key (`uk_recon_open_anomaly` over `IF(status = 'OPEN', CONCAT(account_id, ':', bucket), NULL)`). When `compensateAnomaly` runs under pessimistic row locks on both the anomaly and target account, it **recomputes live `SUM(CREDIT - DEBIT)` inside the lock** rather than trusting the detection-time snapshot. If `liveDiff == 0` (already self-resolved), it transitions the anomaly cleanly to `RESOLVED` without creating any fake 1-cent `ADJUSTMENT` transaction; otherwise it aligns `accounts` to the live journal truth and records an audited `ADJUSTMENT` header in `ledger_transactions`.
- **Trade-Off**: Preserves 100% immutable auditability, eliminates phantom 1-cent adjustments, and protects legitimate transactions posted between anomaly detection and operator compensation from ever being overwritten.

## 5. Multi-Instance Safe Reconciliation (`REPEATABLE READ` Snapshot + Distributed Lock + 2-Pass CAS Redis Repair)

- **Problem**: Running reconciliation across multiple replicas without coordination causes duplicate scans, split-brain drift tracking, and duplicate anomaly rows; scanning MySQL under `READ-COMMITTED` allows `computeGlobalNetSum()` and `findDiscrepantAccounts()` to read inconsistent points in time; holding `@Transactional` across Redis network RTTs pins HikariCP connections.
- **Design Choice**:
  - **Distributed Coordination**: `ReconciliationService` acquires a Redis distributed lock (`ledger:recon:lock`, released atomically via `release_lock.lua`). Scheduled triggers skip cleanly when busy; manual API triggers return `409 RECONCILIATION_IN_PROGRESS`. Suspected drift state is stored in Redis Hash `ledger:recon:suspected_drift` (24h TTL) rather than JVM-local memory.
  - **Consistent Snapshot + Separate Write Tx**: `computeGlobalNetSum()` and `findDiscrepantAccounts()` execute inside ONE single `ISOLATION_REPEATABLE_READ`, `readOnly = true` transaction so InnoDB MVCC guarantees both queries observe the exact same point-in-time snapshot even when MySQL's global isolation is `READ-COMMITTED`. Write transactions (`PROPAGATION_REQUIRES_NEW`) are opened only if anomalies exist.
  - **Non-Transactional Paginated CAS Redis Repair**: After releasing the DB connection, wallets are scanned in 200-row pages; only an identical non-zero `(redis - mysql)` diff persisting across **2 consecutive runs** triggers a fresh DB re-read and `cas_sync_balance.lua`.
- **Trade-Off**: Persistent `kill -9` cache drift heals after two scheduled cycles rather than one, in exchange for multi-instance safety, snapshot consistency, zero false-positive overwrites under active Kafka lag, and zero DB connection pool pinning.

## 6. Large-Scale Reconciliation Evolution (Billions of Ledger Entries)

As `ledger_entries` grows from millions to billions of rows, a full-history `LEFT JOIN` scan (`O(total_historical_entries)`) will eventually exceed acceptable T+0 scan latency. LedgerFlow's clean separation of read-only snapshot scanning from anomaly persistence is designed to evolve along three incremental stages:

1. **EOD Balance Snapshot Table (`account_daily_snapshots`)**:
   - Introduce an append-only daily cutoff table:
     `(account_id, bucket, snapshot_date, closing_balance, last_entry_id, PRIMARY KEY (account_id, bucket, snapshot_date))`.
   - At end-of-day (T+0 UTC midnight), a batch job freezes each active account's verified `closing_balance` alongside the monotonic `last_entry_id` watermark included in that balance.
2. **Incremental Ledger Reconciliation (`snapshot + delta`)**:
   - Instead of summing the entire historical journal, intra-day T+0 reconciliation computes:
     `expected_balance = snapshot.closing_balance + SUM(ledger_entries WHERE account_id = ? AND bucket = ? AND id > snapshot.last_entry_id)`.
   - Leveraging the existing composite index `idx_entries_account_bucket (account_id, bucket, id)`, this reduces reconciliation complexity from `O(total_historical_entries)` to `O(daily_delta_entries)` while preserving 100% mathematical equivalence to full-history verification.
3. **Read-Replica Routing for Reconciliation Queries**:
   - Because `reconcileMysqlLedger()` already isolates its heavy aggregation inside `readOnlyReconTx` (`readOnly = true`, `ISOLATION_REPEATABLE_READ`) and executes anomaly upserts in a separate `writeReconTx`, deploying Spring's `AbstractRoutingDataSource` (keyed by `TransactionSynchronizationManager.isCurrentTransactionReadOnly()`) routes all reconciliation scans transparently to a dedicated MySQL read replica—completely protecting the primary OLTP InnoDB buffer pool while anomaly writes and `compensateAnomaly` remain pinned to the primary.
