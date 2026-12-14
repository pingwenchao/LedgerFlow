package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pingwenchao.ledgerflow.domain.AnomalyStatus;
import com.pingwenchao.ledgerflow.domain.BucketType;
import com.pingwenchao.ledgerflow.domain.HoldRecord;
import com.pingwenchao.ledgerflow.domain.HoldStatus;
import com.pingwenchao.ledgerflow.domain.ReconciliationAnomaly;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AnomalyItem;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.ReconciliationReportResponse;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.LedgerException;
import com.pingwenchao.ledgerflow.repository.HoldRecordRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.repository.ReconciliationAnomalyRepository;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.ReconciliationService;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 16 T+0 Automated Reconciliation, Live Recompute Compensation, Distributed Lock, Open Anomaly Dedup,
 * CAS Redis Drift Self-Healing, Hold Expiry & Prometheus Tests.
 */
class ReconciliationEngineTest extends AbstractIntegrationTest {

    @Autowired
    private LedgerCoreService ledgerService;

    @Autowired
    private ReconciliationService reconciliationService;

    @Autowired
    private HoldRecordRepository holdRepository;

    @Autowired
    private ReconciliationAnomalyRepository anomalyRepository;

    @Autowired
    private LedgerTransactionRepository txRepository;

    @Autowired
    private RedisBalanceCacheService redisCache;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private TestRestTemplate restTemplate;

    private AccountResponse newFundedWallet(long cents) {
        AccountResponse acc = ledgerService.createAccount(
                new CreateAccountRequest("RECON_" + UUID.randomUUID(), "TENANT_R", "CNY"));
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), cents, null));
        return ledgerService.getAccount(acc.id());
    }

    private void cleanupTamperedAccount(Long accountId, long trueAvail, long trueFrozen) {
        jdbcTemplate.update(
                "UPDATE accounts SET available_balance = ?, frozen_balance = ? WHERE id = ?",
                trueAvail, trueFrozen, accountId);
        redisCache.syncBalanceIfCached(accountId, trueAvail);
        List<ReconciliationAnomaly> open = anomalyRepository.findByStatusOrderByIdAsc(AnomalyStatus.OPEN);
        for (ReconciliationAnomaly a : open) {
            if (a.getAccountId().equals(accountId)) {
                a.setStatus(AnomalyStatus.COMPENSATED);
                anomalyRepository.save(a);
            }
        }
    }

    @Test
    void test01_healthyLedgerReconciliationReportsZeroAnomaliesAndGlobalZeroBalance() {
        AccountResponse acc = newFundedWallet(20_000L);
        HoldResponse h = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 8_000L, 600L, null));
        ledgerService.captureHold(h.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(5_000L));

        ReconciliationReportResponse report = reconciliationService.runReconciliation();
        assertThat(report.globalBalanced()).isTrue();
        assertThat(report.globalLedgerNetSum()).isZero();
        assertThat(report.anomalyCount()).isZero();
    }

    @Test
    void test02_tamperedAvailableBalanceInMysqlIsImmediatelyCaughtByReconciliation() {
        AccountResponse acc = newFundedWallet(10_000L);
        try {
            // Simulate unauthorized DB tampering / bug adding +500 phantom cents without ledger entries
            jdbcTemplate.update("UPDATE accounts SET available_balance = available_balance + 500 WHERE id = ?", acc.id());

            ReconciliationReportResponse report = reconciliationService.runReconciliation();
            assertThat(report.anomalyCount()).isGreaterThanOrEqualTo(1);
            AnomalyItem item = report.anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()) && "AVAILABLE".equals(a.bucket()))
                    .findFirst()
                    .orElseThrow();
            assertThat(item.recordedBalance()).isEqualTo(10_500L);
            assertThat(item.computedBalance()).isEqualTo(10_000L);
            assertThat(item.diffAmount()).isEqualTo(500L);
            assertThat(item.status()).isEqualTo("OPEN");

            reconciliationService.compensateAnomaly(item.id(), UUID.randomUUID().toString());
        } finally {
            cleanupTamperedAccount(acc.id(), 10_000L, 0L);
        }
    }

    @Test
    void test03_tamperedFrozenBalanceInMysqlIsCaughtInFrozenBucket() {
        AccountResponse acc = newFundedWallet(15_000L);
        ledgerService.createHold(UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 5_000L, 600L, null));

        try {
            jdbcTemplate.update("UPDATE accounts SET frozen_balance = 4200 WHERE id = ?", acc.id());

            ReconciliationReportResponse report = reconciliationService.runReconciliation();
            AnomalyItem item = report.anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()) && "FROZEN".equals(a.bucket()))
                    .findFirst()
                    .orElseThrow();
            assertThat(item.recordedBalance()).isEqualTo(4_200L);
            assertThat(item.computedBalance()).isEqualTo(5_000L);
            assertThat(item.diffAmount()).isEqualTo(-800L);

            reconciliationService.compensateAnomaly(item.id(), UUID.randomUUID().toString());
        } finally {
            cleanupTamperedAccount(acc.id(), 10_000L, 5_000L);
        }
    }

    @Test
    void test04_compensateAnomalyRestoresBalanceSyncsRedisAndClearsSubsequentReconciliation() {
        AccountResponse acc = newFundedWallet(12_000L);
        try {
            jdbcTemplate.update("UPDATE accounts SET available_balance = 15000 WHERE id = ?", acc.id());
            redisTemplate.opsForValue().set(RedisBalanceCacheService.balanceKey(acc.id()), "15000");

            ReconciliationReportResponse broken = reconciliationService.runReconciliation();
            AnomalyItem anomaly = broken.anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()))
                    .findFirst()
                    .orElseThrow();

            AnomalyItem compensated = reconciliationService.compensateAnomaly(
                    anomaly.id(), "comp-" + UUID.randomUUID());
            assertThat(compensated.status()).isEqualTo("COMPENSATED");
            assertThat(compensated.compensationTx()).startsWith("ADJ_");

            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(12_000L);
            assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                    .isEqualTo("12000");

            ReconciliationReportResponse clean = reconciliationService.runReconciliation();
            assertThat(clean.anomalyCount()).isZero();
        } finally {
            cleanupTamperedAccount(acc.id(), 12_000L, 0L);
        }
    }

    @Test
    void test05_duplicateCompensationOnAlreadyCompensatedAnomalyThrowsConflict() {
        AccountResponse acc = newFundedWallet(8_000L);
        try {
            jdbcTemplate.update("UPDATE accounts SET available_balance = 8100 WHERE id = ?", acc.id());

            AnomalyItem anomaly = reconciliationService.runReconciliation().anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()))
                    .findFirst()
                    .orElseThrow();
            reconciliationService.compensateAnomaly(anomaly.id(), UUID.randomUUID().toString());

            assertThatThrownBy(() -> reconciliationService.compensateAnomaly(
                    anomaly.id(), UUID.randomUUID().toString()))
                    .isInstanceOf(InvalidStateTransitionException.class);
        } finally {
            cleanupTamperedAccount(acc.id(), 8_000L, 0L);
        }
    }

    @Test
    void test06_expiredActiveHoldIsAutomaticallySweptToExpiredAndFundsReturnedToAvailableAndRedis()
            throws Exception {
        AccountResponse acc = newFundedWallet(10_000L);
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(),
                new CreateHoldRequest(acc.id(), 6_000L, 1L, "SHORT_TTL"));

        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(4_000L);
        Thread.sleep(1_250L);

        int swept = ledgerService.expireOverdueHolds();
        assertThat(swept).isGreaterThanOrEqualTo(1);

        HoldRecord updatedHold = holdRepository.findByHoldNo(hold.holdNo()).orElseThrow();
        assertThat(updatedHold.getStatus()).isEqualTo(HoldStatus.EXPIRED);
        assertThat(updatedHold.getReleasedAmount()).isEqualTo(6_000L);

        AccountResponse after = ledgerService.getAccount(acc.id());
        assertThat(after.availableBalance()).isEqualTo(10_000L);
        assertThat(after.frozenBalance()).isZero();
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("10000");
    }

    @Test
    void test07_unexpiredActiveHoldIsNotReleasedBySweeper() {
        AccountResponse acc = newFundedWallet(10_000L);
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(),
                new CreateHoldRequest(acc.id(), 4_000L, 3600L, "LONG_TTL"));

        ledgerService.expireOverdueHolds();

        HoldRecord stillActive = holdRepository.findByHoldNo(hold.holdNo()).orElseThrow();
        assertThat(stillActive.getStatus()).isEqualTo(HoldStatus.ACTIVE);
        assertThat(ledgerService.getAccount(acc.id()).frozenBalance()).isEqualTo(4_000L);
    }

    @Test
    void test08_prometheusActuatorEndpointExposesCustomLedgerMetrics() {
        ResponseEntity<String> resp = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(resp.getBody())
                .contains("ledger_idempotency_hit_total")
                .contains("ledger_reconciliation_anomaly_total")
                .contains("ledger_redis_drift_repaired_total")
                .contains("ledger_redis_sync_error_total")
                .contains("ledger_micro_charge_success_total");
    }

    @Test
    void test09_persistentRedisDriftAfterSimulatedKill9IsDetectedAndRepairedOnSecondPass() {
        reconciliationService.runReconciliation();
        reconciliationService.runReconciliation();

        AccountResponse acc = newFundedWallet(10_000L);
        String key = RedisBalanceCacheService.balanceKey(acc.id());

        redisTemplate.opsForValue().decrement(key, 700L);
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9300");

        ReconciliationReportResponse pass1 = reconciliationService.runReconciliation();
        assertThat(pass1.redisDriftsRepaired()).isZero();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9300");

        ReconciliationReportResponse pass2 = reconciliationService.runReconciliation();
        assertThat(pass2.redisDriftsRepaired()).isEqualTo(1);
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("10000");
    }

    @Test
    void test10_transientRedisDiffDuringActiveKafkaLagIsNotFalsePositiveOverwritten() {
        reconciliationService.runReconciliation();
        reconciliationService.runReconciliation();

        AccountResponse acc = newFundedWallet(10_000L);
        String key = RedisBalanceCacheService.balanceKey(acc.id());

        redisTemplate.opsForValue().decrement(key, 500L);
        ReconciliationReportResponse pass1 = reconciliationService.runReconciliation();
        assertThat(pass1.redisDriftsRepaired()).isZero();

        redisTemplate.opsForValue().decrement(key, 300L);
        ReconciliationReportResponse pass2 = reconciliationService.runReconciliation();
        assertThat(pass2.redisDriftsRepaired()).isZero();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9200");

        redisTemplate.opsForValue().set(key, "10000");
    }

    @Test
    void test11_compensateAnomalyWithSameIdempotencyKeyIsIdempotentReplay() {
        AccountResponse acc = newFundedWallet(9_000L);
        try {
            jdbcTemplate.update("UPDATE accounts SET available_balance = 9400 WHERE id = ?", acc.id());

            AnomalyItem anomaly = reconciliationService.runReconciliation().anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()))
                    .findFirst()
                    .orElseThrow();

            String idem = "comp-idem-" + UUID.randomUUID();
            AnomalyItem first = reconciliationService.compensateAnomaly(anomaly.id(), idem);
            AnomalyItem replay = reconciliationService.compensateAnomaly(anomaly.id(), idem);

            assertThat(first.status()).isEqualTo("COMPENSATED");
            assertThat(replay.status()).isEqualTo("COMPENSATED");
            assertThat(replay.compensationTx()).isEqualTo(first.compensationTx());
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(9_000L);
        } finally {
            cleanupTamperedAccount(acc.id(), 9_000L, 0L);
        }
    }

    @Test
    void test12_compensateAnomalyRecomputesLiveBalancePreservingPostDetectionDeposits() {
        AccountResponse acc = newFundedWallet(10_000L);
        try {
            // T0: Out-of-band tampering adds +500 phantom cents (recorded=10,500 vs journal=10,000)
            jdbcTemplate.update("UPDATE accounts SET available_balance = 10500 WHERE id = ?", acc.id());
            AnomalyItem detected = reconciliationService.runReconciliation().anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()))
                    .findFirst()
                    .orElseThrow();
            assertThat(detected.computedBalance()).isEqualTo(10_000L);

            // T1: User legitimately deposits 50,000 BEFORE operator triggers compensation
            // (recorded becomes 60,500; true ledger_entries SUM becomes 60,000)
            ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 50_000L, "LEGIT_DEP"));
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(60_500L);

            // T2: Compensate anomaly -> MUST recompute live truth (60,000), NEVER overwrite with stale 10,000!
            AnomalyItem compensated = reconciliationService.compensateAnomaly(
                    detected.id(), "live-recomp-" + UUID.randomUUID());
            assertThat(compensated.status()).isEqualTo("COMPENSATED");
            assertThat(compensated.computedBalance()).isEqualTo(60_000L);
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(60_000L);
            assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                    .isEqualTo("60000");

            assertThat(reconciliationService.runReconciliation().anomalyCount()).isZero();
        } finally {
            cleanupTamperedAccount(acc.id(), 60_000L, 0L);
        }
    }

    @Test
    void test13_repeatedReconciliationDeduplicatesOpenAnomaliesPerAccountAndBucket() {
        AccountResponse acc = newFundedWallet(10_000L);
        try {
            jdbcTemplate.update("UPDATE accounts SET available_balance = 10300 WHERE id = ?", acc.id());

            reconciliationService.runReconciliation();
            reconciliationService.runReconciliation();
            reconciliationService.runReconciliation();

            List<ReconciliationAnomaly> openForAccount = anomalyRepository
                    .findByStatusOrderByIdAsc(AnomalyStatus.OPEN).stream()
                    .filter(a -> a.getAccountId().equals(acc.id()))
                    .toList();
            assertThat(openForAccount).hasSize(1);

            reconciliationService.compensateAnomaly(openForAccount.get(0).getId(), UUID.randomUUID().toString());
        } finally {
            cleanupTamperedAccount(acc.id(), 10_000L, 0L);
        }
    }

    @Test
    void test14_casSyncBalanceDoesNotClobberConcurrentRedisTraffic() {
        AccountResponse acc = newFundedWallet(10_000L);
        String key = RedisBalanceCacheService.balanceKey(acc.id());

        // Suppose reconciliation observed drifted value 9,300, but concurrent traffic moved Redis to 9,100
        redisTemplate.opsForValue().set(key, "9100");
        boolean swappedStale = redisCache.casSyncBalance(acc.id(), 9_300L, 10_000L);
        assertThat(swappedStale).isFalse();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9100");

        // Matching expected value 9,100 succeeds atomically
        boolean swappedExact = redisCache.casSyncBalance(acc.id(), 9_100L, 10_000L);
        assertThat(swappedExact).isTrue();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("10000");
    }

    @Test
    void test15_compensateAnomalyWhenLiveDiffIsZeroMarksResolvedWithoutFakeAdjustmentTx() {
        AccountResponse acc = newFundedWallet(10_000L);
        try {
            // T0: Introduce out-of-band drift and detect OPEN anomaly
            jdbcTemplate.update("UPDATE accounts SET available_balance = 10500 WHERE id = ?", acc.id());
            AnomalyItem detected = reconciliationService.runReconciliation().anomalies().stream()
                    .filter(a -> a.accountId().equals(acc.id()) && "AVAILABLE".equals(a.bucket()))
                    .findFirst()
                    .orElseThrow();
            assertThat(detected.status()).isEqualTo("OPEN");

            // T1: Balance is repaired out-of-band before operator runs compensateAnomaly -> liveDiff == 0
            jdbcTemplate.update("UPDATE accounts SET available_balance = 10000 WHERE id = ?", acc.id());

            String idem = "resolve-zero-" + UUID.randomUUID();
            AnomalyItem resolved = reconciliationService.compensateAnomaly(detected.id(), idem);
            assertThat(resolved.status()).isEqualTo("RESOLVED");
            assertThat(resolved.diffAmount()).isZero();
            assertThat(resolved.compensationTx()).isNull();

            // Must NOT create any fake 1-cent ADJUSTMENT transaction!
            assertThat(txRepository.findByAccountIdAndIdempotencyKey(acc.id(), idem)).isEmpty();
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(10_000L);
            assertThat(reconciliationService.runReconciliation().anomalyCount()).isZero();
        } finally {
            cleanupTamperedAccount(acc.id(), 10_000L, 0L);
        }
    }

    @Test
    void test16_distributedLockGuardsConcurrentReconciliationAndUniqueConstraintGuardsOpenAnomaly() {
        String foreignOwner = "other-node-" + UUID.randomUUID();
        boolean acquired = redisCache.acquireLock(RedisBalanceCacheService.RECON_LOCK_KEY, foreignOwner, 30_000L);
        assertThat(acquired).isTrue();
        try {
            // Scheduled run skips silently without error when lock is held by another instance
            assertThat(reconciliationService.runScheduledReconciliation()).isNull();

            // Manual run returns 409 RECONCILIATION_IN_PROGRESS
            assertThatThrownBy(() -> reconciliationService.runReconciliation())
                    .isInstanceOf(LedgerException.class)
                    .satisfies(ex -> {
                        LedgerException le = (LedgerException) ex;
                        assertThat(le.getStatus()).isEqualTo(HttpStatus.CONFLICT);
                        assertThat(le.getErrorCode()).isEqualTo("RECONCILIATION_IN_PROGRESS");
                    });
        } finally {
            assertThat(redisCache.releaseLock(RedisBalanceCacheService.RECON_LOCK_KEY, foreignOwner)).isTrue();
        }

        // Once lock is released, reconciliation succeeds cleanly
        assertThat(reconciliationService.runReconciliation().globalBalanced()).isTrue();

        // Verify DB-level uk_recon_open_anomaly prevents duplicate OPEN rows for same (account_id, bucket)
        AccountResponse acc = newFundedWallet(5_000L);
        ReconciliationAnomaly first = anomalyRepository.saveAndFlush(
                new ReconciliationAnomaly("RECON_LOCK_1", acc.id(), BucketType.AVAILABLE, 5_100L, 5_000L));
        try {
            assertThatThrownBy(() -> anomalyRepository.saveAndFlush(
                    new ReconciliationAnomaly("RECON_LOCK_2", acc.id(), BucketType.AVAILABLE, 5_200L, 5_000L)))
                    .isInstanceOf(DataIntegrityViolationException.class);
        } finally {
            first.setStatus(AnomalyStatus.RESOLVED);
            anomalyRepository.saveAndFlush(first);
        }
    }
}
