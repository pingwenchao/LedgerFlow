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
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository.AccountReconciliationProjection;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.repository.ReconciliationAnomalyRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);
    private static final int REDIS_RECON_PAGE_SIZE = 200;

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final ReconciliationAnomalyRepository anomalyRepository;
    private final RedisBalanceCacheService redisCache;
    private final LedgerMetrics metrics;
    private final TransactionTemplate txTemplate;

    /**
     * Two-consecutive-run confirmation map (accountId -> observed redis - mysql diff)
     * so transient in-flight Kafka lag is NEVER falsely treated as cache corruption,
     * while persistent drift (e.g., process kill -9 between Redis Lua and Kafka send)
     * is automatically detected and CAS-repaired on the second consecutive run.
     */
    private final Map<Long, Long> suspectedRedisDrift = new ConcurrentHashMap<>();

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
        this.txTemplate = new TransactionTemplate(txManager);
    }

    @Scheduled(cron = "${ledgerflow.reconciliation-cron:0 */5 * * * *}")
    public ReconciliationReportResponse runScheduledReconciliation() {
        return runReconciliation();
    }

    /**
     * Runs MySQL ledger reconciliation in a bounded DB transaction, releases the JDBC connection,
     * and then runs paginated non-transactional CAS Redis hot-cache drift repair.
     */
    public ReconciliationReportResponse runReconciliation() {
        String runId = LedgerCoreService.generateNo("RECON");
        MysqlReconResult mysqlResult = txTemplate.execute(status -> reconcileMysqlLedger(runId));
        if (mysqlResult == null) {
            throw new IllegalStateException("MySQL reconciliation returned null");
        }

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
    }

    private record MysqlReconResult(long globalNetSum, boolean globalBalanced, List<AnomalyItem> anomalies) {
    }

    private MysqlReconResult reconcileMysqlLedger(String runId) {
        Long netSumObj = entryRepository.computeGlobalNetSum();
        long globalNetSum = netSumObj != null ? netSumObj : 0L;
        boolean globalBalanced = (globalNetSum == 0L);

        List<AccountReconciliationProjection> discrepantRows = entryRepository.findDiscrepantAccounts();
        List<ReconciliationAnomaly> activeAnomalies = new ArrayList<>();
        int newlyCreated = 0;

        for (AccountReconciliationProjection row : discrepantRows) {
            long recAvail = row.getRecordedAvail() != null ? row.getRecordedAvail() : 0L;
            long compAvail = row.getComputedAvail() != null ? row.getComputedAvail() : 0L;
            if (recAvail != compAvail) {
                UpsertResult up = upsertOpenAnomaly(runId, row.getAccountId(), BucketType.AVAILABLE, recAvail, compAvail);
                activeAnomalies.add(up.anomaly());
                if (up.created()) {
                    newlyCreated++;
                }
            }

            long recFrozen = row.getRecordedFrozen() != null ? row.getRecordedFrozen() : 0L;
            long compFrozen = row.getComputedFrozen() != null ? row.getComputedFrozen() : 0L;
            if (recFrozen != compFrozen) {
                UpsertResult up = upsertOpenAnomaly(runId, row.getAccountId(), BucketType.FROZEN, recFrozen, compFrozen);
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
        return new MysqlReconResult(globalNetSum, globalBalanced, dtoItems);
    }

    private record UpsertResult(ReconciliationAnomaly anomaly, boolean created) {
    }

    private UpsertResult upsertOpenAnomaly(
            String runId,
            Long accountId,
            BucketType bucket,
            long recordedBalance,
            long computedBalance) {
        Optional<ReconciliationAnomaly> existingOpen =
                anomalyRepository.findFirstByAccountIdAndBucketAndStatus(accountId, bucket, AnomalyStatus.OPEN);
        if (existingOpen.isPresent()) {
            ReconciliationAnomaly existing = existingOpen.get();
            existing.updateBalances(recordedBalance, computedBalance);
            return new UpsertResult(anomalyRepository.save(existing), false);
        }
        ReconciliationAnomaly created = anomalyRepository.save(new ReconciliationAnomaly(
                runId, accountId, bucket, recordedBalance, computedBalance));
        return new UpsertResult(created, true);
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
                    suspectedRedisDrift.remove(accountId);
                    continue;
                }

                long cachedBal = cachedOpt.get();
                long dbBal = wallet.getAvailableBalance();
                long drift = cachedBal - dbBal;

                if (drift == 0L) {
                    suspectedRedisDrift.remove(accountId);
                    continue;
                }

                Long prevDrift = suspectedRedisDrift.get(accountId);
                if (prevDrift != null && prevDrift.longValue() == drift) {
                    // Re-read fresh DB balance right before CAS repair to avoid syncing a stale page snapshot
                    long freshDbBal = accountRepository.findById(accountId)
                            .map(Account::getAvailableBalance)
                            .orElse(dbBal);
                    if (cachedBal - freshDbBal != drift) {
                        suspectedRedisDrift.put(accountId, cachedBal - freshDbBal);
                        continue;
                    }
                    // Atomic CAS Lua script: only overwrites Redis if current value STILL equals cachedBal,
                    // ensuring concurrent live billing traffic is never clobbered!
                    boolean swapped = redisCache.casSyncBalance(accountId, cachedBal, freshDbBal);
                    suspectedRedisDrift.remove(accountId);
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
                    suspectedRedisDrift.put(accountId, drift);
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
     * between anomaly detection and compensation are NEVER overwritten by a stale anomaly snapshot!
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
                absDiff > 0 ? absDiff : 1L,
                "ANOMALY_" + anomaly.getId());
        adjTx.setRequestHash(requestHash);
        txRepository.saveAndFlush(adjTx);

        anomaly.updateBalances(currentRecorded, authoritativeBalance);
        anomaly.setStatus(AnomalyStatus.COMPENSATED);
        anomaly.setCompensationTx(txNo);
        anomalyRepository.saveAndFlush(anomaly);

        long targetId = target.getId();
        boolean syncRedis = (anomaly.getBucket() == BucketType.AVAILABLE && liveDiff != 0);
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
