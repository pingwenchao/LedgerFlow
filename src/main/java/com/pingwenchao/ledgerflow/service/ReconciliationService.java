package com.pingwenchao.ledgerflow.service;

import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AnomalyStatus;
import com.pingwenchao.ledgerflow.domain.BucketType;
import com.pingwenchao.ledgerflow.domain.EntryDirection;
import com.pingwenchao.ledgerflow.domain.LedgerEntry;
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
import java.util.TreeSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final ReconciliationAnomalyRepository anomalyRepository;
    private final RedisBalanceCacheService redisCache;
    private final LedgerMetrics metrics;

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
            log.warn("Reconciliation run {} detected {} balance anomaly(ies)!", runId, savedAnomalies.size());
        }

        List<AnomalyItem> dtoItems = savedAnomalies.stream()
                .map(ReconciliationService::toAnomalyItem)
                .toList();

        return new ReconciliationReportResponse(
                runId,
                globalNetSum,
                globalBalanced,
                dtoItems.size(),
                dtoItems,
                Instant.now());
    }

    /**
     * Compensate an OPEN balance anomaly either by restoring tampered account state to match
     * the immutable double-entry ledger sum OR by posting an audited ADJUSTMENT double-entry tx.
     * Here we post an audited ADJUSTMENT double-entry against SYS_CLEARING_CNY when synchronizing
     * ledger entries, OR align the tampered recorded balance back to the immutable journal truth
     * while logging an audit transaction!
     */
    @Transactional
    public AnomalyItem compensateAnomaly(Long anomalyId, String idempotencyKey) {
        String idem = LedgerCoreService.normalizeIdempotencyKey(idempotencyKey);
        ReconciliationAnomaly anomaly = anomalyRepository.findById(anomalyId)
                .orElseThrow(() -> new ResourceNotFoundException("Reconciliation anomaly not found: " + anomalyId));

        if (anomaly.getStatus() != AnomalyStatus.OPEN) {
            throw new InvalidStateTransitionException("Anomaly " + anomalyId + " is already " + anomaly.getStatus());
        }

        String clearingNo = LedgerCoreService.clearingAccountNoFor(anomaly.getAccountId());
        Long clearingId = accountRepository.findIdByAccountNo(clearingNo)
                .orElseThrow(() -> new IllegalStateException("Missing " + clearingNo));

        TreeSet<Long> ids = new TreeSet<>(List.of(anomaly.getAccountId(), clearingId));
        List<Account> locked = accountRepository.findAllByIdsForUpdateOrdered(ids);
        Account target = locked.stream().filter(a -> a.getId().equals(anomaly.getAccountId())).findFirst()
                .orElseThrow(() -> new ResourceNotFoundException("Account missing: " + anomaly.getAccountId()));

        // Immutable ledger_entries are the mathematical source of truth:
        // restore tampered recorded balance back to computed ledger sum, OR if diff == 0 mark resolved.
        // Additionally record an ADJUSTMENT audit transaction record (amount = abs(diff)) so every
        // administrative correction leaves an immutable audit trail without unbalancing ledger_entries!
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

        if (anomaly.getBucket() == BucketType.AVAILABLE && diff != 0) {
            redisCache.applyDeltaIfCached(target.getId(), -diff);
        }
        metrics.recordTx(TxType.ADJUSTMENT.name());
        return toAnomalyItem(anomaly);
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
