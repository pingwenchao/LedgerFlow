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
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final ReconciliationAnomalyRepository anomalyRepository;
    private final RedisBalanceCacheService redisCache;
    private final LedgerMetrics metrics;

    /**
     * Two-consecutive-run confirmation map (accountId -> observed redis - mysql diff)
     * so transient in-flight Kafka lag is NEVER falsely treated as cache corruption,
     * while persistent drift (e.g., process kill -9 between Redis Lua and Kafka send)
     * is automatically detected and repaired on the second consecutive run.
     */
    private final Map<Long, Long> suspectedRedisDrift = new ConcurrentHashMap<>();

    public ReconciliationService(
            AccountRepository accountRepository,
            LedgerTransactionRepository txRepository,
            LedgerEntryRepository entryRepository,
            ReconciliationAnomalyRepository anomalyRepository,
            RedisBalanceCacheService redisCache,
            LedgerMetrics metrics) {
        this.accountRepository = accountRepository;
        this.txRepository = txRepository;
        this.entryRepository = entryRepository;
        this.anomalyRepository = anomalyRepository;
        this.redisCache = redisCache;
        this.metrics = metrics;
    }

    @Scheduled(cron = "${ledgerflow.reconciliation-cron:0 */5 * * * *}")
    @Transactional
    public ReconciliationReportResponse runScheduledReconciliation() {
        return runReconciliation();
    }

    @Transactional
    public ReconciliationReportResponse runReconciliation() {
        String runId = LedgerCoreService.generateNo("RECON");
        Long netSumObj = entryRepository.computeGlobalNetSum();
        long globalNetSum = netSumObj != null ? netSumObj : 0L;
        boolean globalBalanced = (globalNetSum == 0L);

        List<AccountReconciliationProjection> discrepantRows = entryRepository.findDiscrepantAccounts();
        List<ReconciliationAnomaly> savedAnomalies = new ArrayList<>();

        for (AccountReconciliationProjection row : discrepantRows) {
            long recAvail = row.getRecordedAvail() != null ? row.getRecordedAvail() : 0L;
            long compAvail = row.getComputedAvail() != null ? row.getComputedAvail() : 0L;
            if (recAvail != compAvail) {
                savedAnomalies.add(anomalyRepository.save(new ReconciliationAnomaly(
                        runId, row.getAccountId(), BucketType.AVAILABLE, recAvail, compAvail)));
            }

            long recFrozen = row.getRecordedFrozen() != null ? row.getRecordedFrozen() : 0L;
            long compFrozen = row.getComputedFrozen() != null ? row.getComputedFrozen() : 0L;
            if (recFrozen != compFrozen) {
                savedAnomalies.add(anomalyRepository.save(new ReconciliationAnomaly(
                        runId, row.getAccountId(), BucketType.FROZEN, recFrozen, compFrozen)));
            }
        }

        if (!savedAnomalies.isEmpty()) {
            metrics.recordReconciliationAnomalies(savedAnomalies.size());
            log.warn("Reconciliation run {} detected {} MySQL ledger anomaly(ies)!", runId, savedAnomalies.size());
        }

        // Detect and self-heal persistent Redis-vs-MySQL balance drift (e.g. kill -9 crash
        // right after pre_deduct.lua before Kafka send, or post-TTL duplicate replay).
        int redisDriftsRepaired = reconcileRedisHotCacheDrift(runId);

        List<AnomalyItem> dtoItems = savedAnomalies.stream()
                .map(ReconciliationService::toAnomalyItem)
                .toList();

        return new ReconciliationReportResponse(
                runId,
                globalNetSum,
                globalBalanced,
                dtoItems.size(),
                redisDriftsRepaired,
                dtoItems,
                Instant.now());
    }

    private int reconcileRedisHotCacheDrift(String runId) {
        List<Account> wallets = accountRepository.findByAccountTypeOrderByIdAsc(AccountType.USER_WALLET);
        int repairedCount = 0;

        for (Account wallet : wallets) {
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
                // Identical non-zero drift persisted across 2 consecutive reconciliation runs ->
                // confirmed stuck/orphaned pre-deduction (not active Kafka lag). Authoritatively repair Redis.
                redisCache.forceSyncBalance(accountId, dbBal);
                suspectedRedisDrift.remove(accountId);
                repairedCount++;
                log.warn(
                        "Reconciliation run {} repaired persistent Redis drift for account {}: redis={} -> synced to mysql={}",
                        runId, accountId, cachedBal, dbBal);
            } else {
                // First observation or actively changing drift (likely in-flight Kafka batch lag): record & wait
                suspectedRedisDrift.put(accountId, drift);
                log.debug(
                        "Reconciliation run {} observed transient Redis diff for account {}: redis={}, mysql={}, diff={}",
                        runId, accountId, cachedBal, dbBal, drift);
            }
        }

        if (repairedCount > 0) {
            metrics.recordRedisDriftRepaired(repairedCount);
        }
        return repairedCount;
    }

    /**
     * Compensate an OPEN balance anomaly under a pessimistic row lock with strict Idempotency-Key support.
     * Restores the tampered accounts table balance back to the immutable append-only ledger_entries truth
     * while persisting an audited ADJUSTMENT transaction header (without unbalancing ledger_entries).
     */
    @Transactional
    public AnomalyItem compensateAnomaly(Long anomalyId, String idempotencyKey) {
        String idem = LedgerCoreService.normalizeIdempotencyKey(idempotencyKey);
        ReconciliationAnomaly anomaly = anomalyRepository.findByIdForUpdate(anomalyId)
                .orElseThrow(() -> new ResourceNotFoundException("Reconciliation anomaly not found: " + anomalyId));

        // Idempotent replay check: same Idempotency-Key returning an already-compensated anomaly succeeds cleanly
        Optional<LedgerTransaction> existingTx =
                txRepository.findByAccountIdAndIdempotencyKey(anomaly.getAccountId(), idem);
        if (existingTx.isPresent()
                && anomaly.getStatus() == AnomalyStatus.COMPENSATED
                && existingTx.get().getTxNo().equals(anomaly.getCompensationTx())) {
            metrics.recordIdempotentHit();
            return toAnomalyItem(anomaly);
        }

        if (anomaly.getStatus() != AnomalyStatus.OPEN) {
            throw new InvalidStateTransitionException("Anomaly " + anomalyId + " is already " + anomaly.getStatus());
        }

        List<Account> locked = accountRepository.findAllByIdsForUpdateOrdered(List.of(anomaly.getAccountId()));
        Account target = locked.stream()
                .filter(a -> a.getId().equals(anomaly.getAccountId()))
                .findFirst()
                .orElseThrow(() -> new ResourceNotFoundException("Account missing: " + anomaly.getAccountId()));

        long diff = anomaly.getRecordedBalance() - anomaly.getComputedBalance();
        long absDiff = Math.abs(diff);

        if (anomaly.getBucket() == BucketType.AVAILABLE) {
            target.setAvailableBalance(anomaly.getComputedBalance());
        } else {
            target.setFrozenBalance(anomaly.getComputedBalance());
        }
        accountRepository.saveAndFlush(target);

        String txNo = LedgerCoreService.generateNo("ADJ");
        txRepository.saveAndFlush(new LedgerTransaction(
                txNo,
                target.getId(),
                idem,
                TxType.ADJUSTMENT,
                absDiff > 0 ? absDiff : 1L,
                "ANOMALY_" + anomaly.getId()));

        anomaly.setStatus(AnomalyStatus.COMPENSATED);
        anomaly.setCompensationTx(txNo);
        anomalyRepository.saveAndFlush(anomaly);

        long targetId = target.getId();
        boolean syncRedis = (anomaly.getBucket() == BucketType.AVAILABLE && diff != 0);
        long authoritativeAvail = anomaly.getComputedBalance();
        registerAfterCommit(() -> {
            if (syncRedis) {
                redisCache.syncBalanceIfCached(targetId, authoritativeAvail);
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
