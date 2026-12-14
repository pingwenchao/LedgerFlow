package com.pingwenchao.ledgerflow.service;

import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AccountType;
import com.pingwenchao.ledgerflow.domain.AnomalyStatus;
import com.pingwenchao.ledgerflow.domain.BucketType;
import com.pingwenchao.ledgerflow.domain.LedgerTransaction;
import com.pingwenchao.ledgerflow.domain.ReconciliationAnomaly;
import com.pingwenchao.ledgerflow.domain.TxType;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AnomalyItem;
import com.pingwenchao.ledgerflow.dto.ApiDtos.ReconciliationReportResponse;
import com.pingwenchao.ledgerflow.exception.IdempotencyConflictException;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.LedgerException;
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository.AccountReconciliationProjection;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.repository.ReconciliationAnomalyRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);
    private static final int REDIS_RECON_PAGE_SIZE = 200;
    private static final long RECON_LOCK_TTL_MS = 120_000L;

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final ReconciliationAnomalyRepository anomalyRepository;
    private final RedisBalanceCacheService redisCache;
    private final LedgerMetrics metrics;
    private final TransactionTemplate readOnlyReconTx;
    private final TransactionTemplate writeReconTx;

    public ReconciliationService(
            AccountRepository accountRepository,
            LedgerTransactionRepository txRepository,
            LedgerEntryRepository entryRepository,
            ReconciliationAnomalyRepository anomalyRepository,
            RedisBalanceCacheService redisCache,
            LedgerMetrics metrics,
            PlatformTransactionManager txManager) {
        this.accountRepository = accountRepository;
        this.txRepository = txRepository;
        this.entryRepository = entryRepository;
        this.anomalyRepository = anomalyRepository;
        this.redisCache = redisCache;
        this.metrics = metrics;

        this.readOnlyReconTx = new TransactionTemplate(txManager);
        this.readOnlyReconTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.readOnlyReconTx.setReadOnly(true);

        this.writeReconTx = new TransactionTemplate(txManager);
        this.writeReconTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Scheduled(cron = "${ledgerflow.reconciliation-cron:0 */5 * * * *}")
    public ReconciliationReportResponse runScheduledReconciliation() {
        return runReconciliationInternal(false);
    }

    /**
     * Runs MySQL ledger reconciliation in a single REPEATABLE READ read-only snapshot,
     * persists any discrepancies in a separate write transaction, releases the JDBC connection,
     * and then runs paginated non-transactional CAS Redis hot-cache drift repair under a
     * Redis distributed lock for multi-instance safety.
     */
    public ReconciliationReportResponse runReconciliation() {
        return runReconciliationInternal(true);
    }

    private ReconciliationReportResponse runReconciliationInternal(boolean failOnBusyLock) {
        String lockOwner = UUID.randomUUID().toString();
        boolean acquired = redisCache.acquireLock(
                RedisBalanceCacheService.RECON_LOCK_KEY, lockOwner, RECON_LOCK_TTL_MS);
        if (!acquired) {
            if (failOnBusyLock) {
                throw new LedgerException(
                        HttpStatus.CONFLICT,
                        "RECONCILIATION_IN_PROGRESS",
                        "Another reconciliation run is currently in progress");
            }
            log.info("Skipping scheduled reconciliation because another instance holds {}",
                    RedisBalanceCacheService.RECON_LOCK_KEY);
            return null;
        }

        try {
            String runId = LedgerCoreService.generateNo("RECON");
            MysqlReconResult mysqlResult = reconcileMysqlLedger(runId);

            // Execute Redis drift scan & CAS self-healing OUTSIDE any MySQL transaction
            int redisDriftsRepaired = reconcileRedisHotCacheDrift(runId);

            return new ReconciliationReportResponse(
                    runId,
                    mysqlResult.globalNetSum(),
                    mysqlResult.globalBalanced(),
                    mysqlResult.anomalies().size(),
                    redisDriftsRepaired,
                    mysqlResult.anomalies(),
                    Instant.now());
        } finally {
            try {
                redisCache.releaseLock(RedisBalanceCacheService.RECON_LOCK_KEY, lockOwner);
            } catch (Exception ex) {
                log.warn("Failed to release reconciliation lock {}: {}",
                        RedisBalanceCacheService.RECON_LOCK_KEY, ex.getMessage());
            }
        }
    }

    private record DiscrepantRow(
            Long accountId,
            long recordedAvail,
            long computedAvail,
            long recordedFrozen,
            long computedFrozen) {
    }

    private record ReconReadSnapshot(long globalNetSum, boolean globalBalanced, List<DiscrepantRow> discrepantRows) {
    }

    private record MysqlReconResult(long globalNetSum, boolean globalBalanced, List<AnomalyItem> anomalies) {
    }

    private MysqlReconResult reconcileMysqlLedger(String runId) {
        // Execute both global zero-sum check and per-account bucket scan inside ONE single
        // REPEATABLE READ read-only transaction so both queries observe the exact same MVCC snapshot
        // even when MySQL's global isolation level is READ-COMMITTED!
        ReconReadSnapshot snapshot = readOnlyReconTx.execute(status -> {
            Long netSumObj = entryRepository.computeGlobalNetSum();
            long globalNetSum = netSumObj != null ? netSumObj : 0L;
            boolean globalBalanced = (globalNetSum == 0L);

            List<AccountReconciliationProjection> projections = entryRepository.findDiscrepantAccounts();
            List<DiscrepantRow> rows = new ArrayList<>(projections.size());
            for (AccountReconciliationProjection p : projections) {
                rows.add(new DiscrepantRow(
                        p.getAccountId(),
                        p.getRecordedAvail() != null ? p.getRecordedAvail() : 0L,
                        p.getComputedAvail() != null ? p.getComputedAvail() : 0L,
                        p.getRecordedFrozen() != null ? p.getRecordedFrozen() : 0L,
                        p.getComputedFrozen() != null ? p.getComputedFrozen() : 0L));
            }
            return new ReconReadSnapshot(globalNetSum, globalBalanced, rows);
        });
        if (snapshot == null) {
            throw new IllegalStateException("MySQL reconciliation snapshot returned null");
        }

        if (snapshot.discrepantRows().isEmpty()) {
            return new MysqlReconResult(snapshot.globalNetSum(), snapshot.globalBalanced(), List.of());
        }

        // Persist detected anomalies in separate write transaction(s) only when discrepancies exist.
        List<ReconciliationAnomaly> activeAnomalies = new ArrayList<>();
        int newlyCreated = 0;

        for (DiscrepantRow row : snapshot.discrepantRows()) {
            if (row.recordedAvail() != row.computedAvail()) {
                UpsertResult up = upsertOpenAnomaly(
                        runId, row.accountId(), BucketType.AVAILABLE, row.recordedAvail(), row.computedAvail());
                activeAnomalies.add(up.anomaly());
                if (up.created()) {
                    newlyCreated++;
                }
            }
            if (row.recordedFrozen() != row.computedFrozen()) {
                UpsertResult up = upsertOpenAnomaly(
                        runId, row.accountId(), BucketType.FROZEN, row.recordedFrozen(), row.computedFrozen());
                activeAnomalies.add(up.anomaly());
                if (up.created()) {
                    newlyCreated++;
                }
            }
        }

        if (newlyCreated > 0) {
            metrics.recordReconciliationAnomalies(newlyCreated);
            log.warn("Reconciliation run {} detected {} new MySQL ledger anomaly(ies)!", runId, newlyCreated);
        }

        List<AnomalyItem> dtoItems = activeAnomalies.stream()
                .map(ReconciliationService::toAnomalyItem)
                .toList();
        return new MysqlReconResult(snapshot.globalNetSum(), snapshot.globalBalanced(), dtoItems);
    }

    private record UpsertResult(ReconciliationAnomaly anomaly, boolean created) {
    }

    private UpsertResult upsertOpenAnomaly(
            String runId,
            Long accountId,
            BucketType bucket,
            long recordedBalance,
            long computedBalance) {
        try {
            return writeReconTx.execute(status -> {
                Optional<ReconciliationAnomaly> existingOpen =
                        anomalyRepository.findFirstByAccountIdAndBucketAndStatus(accountId, bucket, AnomalyStatus.OPEN);
                if (existingOpen.isPresent()) {
                    ReconciliationAnomaly existing = existingOpen.get();
                    existing.updateBalances(recordedBalance, computedBalance);
                    return new UpsertResult(anomalyRepository.saveAndFlush(existing), false);
                }
                ReconciliationAnomaly created = anomalyRepository.saveAndFlush(new ReconciliationAnomaly(
                        runId, accountId, bucket, recordedBalance, computedBalance));
                return new UpsertResult(created, true);
            });
        } catch (DataIntegrityViolationException dupEx) {
            // Concurrent writer won uk_recon_open_anomaly -> re-fetch winning OPEN row in a fresh tx
            return writeReconTx.execute(status -> {
                ReconciliationAnomaly winner = anomalyRepository
                        .findFirstByAccountIdAndBucketAndStatus(accountId, bucket, AnomalyStatus.OPEN)
                        .orElseThrow(() -> dupEx);
                winner.updateBalances(recordedBalance, computedBalance);
                return new UpsertResult(anomalyRepository.saveAndFlush(winner), false);
            });
        }
    }

    private int reconcileRedisHotCacheDrift(String runId) {
        int repairedCount = 0;
        int page = 0;

        while (true) {
            Page<Account> walletPage = accountRepository.findByAccountTypeOrderByIdAsc(
                    AccountType.USER_WALLET, PageRequest.of(page, REDIS_RECON_PAGE_SIZE));
            for (Account wallet : walletPage.getContent()) {
                Long accountId = wallet.getId();
                Optional<Long> cachedOpt = redisCache.getCachedBalance(accountId);
                if (cachedOpt.isEmpty()) {
                    redisCache.clearSuspectedRedisDrift(accountId);
                    continue;
                }

                long cachedBal = cachedOpt.get();
                long dbBal = wallet.getAvailableBalance();
                long drift = cachedBal - dbBal;

                if (drift == 0L) {
                    redisCache.clearSuspectedRedisDrift(accountId);
                    continue;
                }

                Optional<Long> prevDriftOpt = redisCache.getSuspectedRedisDrift(accountId);
                if (prevDriftOpt.isPresent() && prevDriftOpt.get().longValue() == drift) {
                    // Re-read fresh DB balance right before CAS repair to avoid syncing a stale page snapshot
                    long freshDbBal = accountRepository.findById(accountId)
                            .map(Account::getAvailableBalance)
                            .orElse(dbBal);
                    if (cachedBal - freshDbBal != drift) {
                        redisCache.putSuspectedRedisDrift(accountId, cachedBal - freshDbBal);
                        continue;
                    }
                    // Atomic CAS Lua script: only overwrites Redis if current value STILL equals cachedBal,
                    // ensuring concurrent live billing traffic is never clobbered!
                    boolean swapped = redisCache.casSyncBalance(accountId, cachedBal, freshDbBal);
                    redisCache.clearSuspectedRedisDrift(accountId);
                    if (swapped) {
                        repairedCount++;
                        log.warn(
                                "Reconciliation run {} CAS-repaired persistent Redis drift for account {}: redis={} -> mysql={}",
                                runId, accountId, cachedBal, freshDbBal);
                    } else {
                        log.debug(
                                "Reconciliation run {} skipped CAS repair for account {} due to concurrent traffic",
                                runId, accountId);
                    }
                } else {
                    // First observation or actively changing drift (likely in-flight Kafka batch lag): record & wait
                    redisCache.putSuspectedRedisDrift(accountId, drift);
                    log.debug(
                            "Reconciliation run {} observed transient Redis diff for account {}: redis={}, mysql={}, diff={}",
                            runId, accountId, cachedBal, dbBal, drift);
                }
            }
            if (!walletPage.hasNext()) {
                break;
            }
            page++;
        }

        if (repairedCount > 0) {
            metrics.recordRedisDriftRepaired(repairedCount);
        }
        return repairedCount;
    }

    /**
     * Compensate an OPEN balance anomaly under a pessimistic row lock with strict Idempotency-Key support.
     * Recomputes live SUM(CREDIT - DEBIT) inside the row lock so legitimate deposits/charges posted
     * between anomaly detection and compensation are NEVER overwritten by a stale anomaly snapshot.
     * If the live discrepancy has already self-resolved (liveDiff == 0), marks the anomaly RESOLVED
     * without generating a fake ADJUSTMENT transaction.
     */
    @Transactional
    public AnomalyItem compensateAnomaly(Long anomalyId, String idempotencyKey) {
        String idem = LedgerCoreService.normalizeIdempotencyKey(idempotencyKey);
        ReconciliationAnomaly anomaly = anomalyRepository.findByIdForUpdate(anomalyId)
                .orElseThrow(() -> new ResourceNotFoundException("Reconciliation anomaly not found: " + anomalyId));
        String requestHash = LedgerCoreService.computeRequestHash(
                "ADJUSTMENT", anomaly.getAccountId(), 0L, "ANOMALY_" + anomaly.getId());

        // Idempotent replay check: same Idempotency-Key returning an already-compensated anomaly succeeds cleanly
        Optional<LedgerTransaction> existingTx =
                txRepository.findByAccountIdAndIdempotencyKey(anomaly.getAccountId(), idem);
        if (existingTx.isPresent()) {
            LedgerTransaction tx = existingTx.get();
            if (anomaly.getStatus() == AnomalyStatus.COMPENSATED
                    && tx.getTxNo().equals(anomaly.getCompensationTx())) {
                metrics.recordIdempotentHit();
                return toAnomalyItem(anomaly);
            }
            throw new IdempotencyConflictException(
                    "Idempotency-Key '" + idem + "' was already used for transaction " + tx.getTxNo());
        }

        if (anomaly.getStatus() != AnomalyStatus.OPEN) {
            throw new InvalidStateTransitionException("Anomaly " + anomalyId + " is already " + anomaly.getStatus());
        }

        List<Account> locked = accountRepository.findAllByIdsForUpdateOrdered(List.of(anomaly.getAccountId()));
        Account target = locked.stream()
                .filter(a -> a.getId().equals(anomaly.getAccountId()))
                .findFirst()
                .orElseThrow(() -> new ResourceNotFoundException("Account missing: " + anomaly.getAccountId()));

        // LIVE recompute authoritative balance under pessimistic row lock (never trust stale snapshot!)
        Long liveComputedObj = entryRepository.computeAccountBucketNetBalance(
                target.getId(), anomaly.getBucket().name());
        long authoritativeBalance = liveComputedObj != null ? liveComputedObj : 0L;
        long currentRecorded = anomaly.getBucket() == BucketType.AVAILABLE
                ? target.getAvailableBalance()
                : target.getFrozenBalance();
        long liveDiff = currentRecorded - authoritativeBalance;

        // If the discrepancy has already cleared (e.g. out-of-band fix or transient mismatch),
        // mark RESOLVED with no fake ADJUSTMENT transaction, no account mutation, and no Redis sync.
        if (liveDiff == 0L) {
            anomaly.updateBalances(currentRecorded, authoritativeBalance);
            anomaly.setStatus(AnomalyStatus.RESOLVED);
            anomaly.setCompensationTx(null);
            anomalyRepository.saveAndFlush(anomaly);
            return toAnomalyItem(anomaly);
        }

        long absDiff = Math.abs(liveDiff);
        if (anomaly.getBucket() == BucketType.AVAILABLE) {
            target.setAvailableBalance(authoritativeBalance);
        } else {
            target.setFrozenBalance(authoritativeBalance);
        }
        accountRepository.saveAndFlush(target);

        String txNo = LedgerCoreService.generateNo("ADJ");
        LedgerTransaction adjTx = new LedgerTransaction(
                txNo,
                target.getId(),
                idem,
                TxType.ADJUSTMENT,
                absDiff,
                "ANOMALY_" + anomaly.getId());
        adjTx.setRequestHash(requestHash);
        txRepository.saveAndFlush(adjTx);

        anomaly.updateBalances(currentRecorded, authoritativeBalance);
        anomaly.setStatus(AnomalyStatus.COMPENSATED);
        anomaly.setCompensationTx(txNo);
        anomalyRepository.saveAndFlush(anomaly);

        long targetId = target.getId();
        boolean syncRedis = (anomaly.getBucket() == BucketType.AVAILABLE);
        registerAfterCommit(() -> {
            if (syncRedis) {
                try {
                    redisCache.syncBalanceIfCached(targetId, authoritativeBalance);
                } catch (Exception ex) {
                    log.warn("Post-commit Redis syncBalanceIfCached failed for account {}: {}",
                            targetId, ex.getMessage());
                    metrics.recordRedisSyncError();
                }
            }
            metrics.recordTx(TxType.ADJUSTMENT.name());
        });
        return toAnomalyItem(anomaly);
    }

    private static void registerAfterCommit(Runnable action) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }

    public static AnomalyItem toAnomalyItem(ReconciliationAnomaly a) {
        return new AnomalyItem(
                a.getId(),
                a.getRunId(),
                a.getAccountId(),
                a.getBucket().name(),
                a.getRecordedBalance(),
                a.getComputedBalance(),
                a.getDiffAmount(),
                a.getStatus().name(),
                a.getCompensationTx());
    }
}
