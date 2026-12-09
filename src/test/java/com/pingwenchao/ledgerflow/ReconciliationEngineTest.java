package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pingwenchao.ledgerflow.domain.HoldRecord;
import com.pingwenchao.ledgerflow.domain.HoldStatus;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AnomalyItem;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.ReconciliationReportResponse;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.repository.HoldRecordRepository;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.ReconciliationService;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 11 T+0 Automated Reconciliation, Redis Drift Self-Healing, Anomaly Compensation, Hold Expiry & Prometheus Tests.
 */
class ReconciliationEngineTest extends AbstractIntegrationTest {

    @Autowired
    private LedgerCoreService ledgerService;

    @Autowired
    private ReconciliationService reconciliationService;

    @Autowired
    private HoldRecordRepository holdRepository;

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

        // Compensate immediately so subsequent tests see a clean ledger
        reconciliationService.compensateAnomaly(item.id(), UUID.randomUUID().toString());
    }

    @Test
    void test03_tamperedFrozenBalanceInMysqlIsCaughtInFrozenBucket() {
        AccountResponse acc = newFundedWallet(15_000L);
        ledgerService.createHold(UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 5_000L, 600L, null));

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
    }

    @Test
    void test04_compensateAnomalyRestoresBalanceSyncsRedisAndClearsSubsequentReconciliation() {
        AccountResponse acc = newFundedWallet(12_000L);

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
    }

    @Test
    void test05_duplicateCompensationOnAlreadyCompensatedAnomalyThrowsConflict() {
        AccountResponse acc = newFundedWallet(8_000L);
        jdbcTemplate.update("UPDATE accounts SET available_balance = 8100 WHERE id = ?", acc.id());

        AnomalyItem anomaly = reconciliationService.runReconciliation().anomalies().stream()
                .filter(a -> a.accountId().equals(acc.id()))
                .findFirst()
                .orElseThrow();
        reconciliationService.compensateAnomaly(anomaly.id(), UUID.randomUUID().toString());

        assertThatThrownBy(() -> reconciliationService.compensateAnomaly(
                anomaly.id(), UUID.randomUUID().toString()))
                .isInstanceOf(InvalidStateTransitionException.class);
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
                .contains("ledger_micro_charge_success_total");
    }

    @Test
    void test09_persistentRedisDriftAfterSimulatedKill9IsDetectedAndRepairedOnSecondPass() {
        // Flush any pre-existing drift from earlier test classes so counts are strictly isolated
        reconciliationService.runReconciliation();
        reconciliationService.runReconciliation();

        AccountResponse acc = newFundedWallet(10_000L);
        String key = RedisBalanceCacheService.balanceKey(acc.id());

        // Simulate process kill -9 right after pre_deduct.lua before Kafka publish:
        // Redis drops by 700 cents while MySQL never receives the event.
        redisTemplate.opsForValue().decrement(key, 700L);
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9300");

        // 1st reconciliation pass: observes suspected drift (-700), waits one cycle to avoid clobbering Kafka lag
        ReconciliationReportResponse pass1 = reconciliationService.runReconciliation();
        assertThat(pass1.redisDriftsRepaired()).isZero();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9300");

        // 2nd consecutive pass with identical persistent drift -> authoritatively repaired back to MySQL 10,000!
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

        // Simulate active in-flight Kafka lag: Redis = 9,500 while MySQL = 10,000
        redisTemplate.opsForValue().decrement(key, 500L);
        ReconciliationReportResponse pass1 = reconciliationService.runReconciliation();
        assertThat(pass1.redisDriftsRepaired()).isZero();

        // Traffic keeps flowing before 2nd pass (diff changes from -500 to -800 -> active lag, not stuck crash)
        redisTemplate.opsForValue().decrement(key, 300L);
        ReconciliationReportResponse pass2 = reconciliationService.runReconciliation();
        assertThat(pass2.redisDriftsRepaired()).isZero();
        assertThat(redisTemplate.opsForValue().get(key)).isEqualTo("9200");

        // Clean up cache key so later tests stay pristine
        redisTemplate.opsForValue().set(key, "10000");
    }

    @Test
    void test11_compensateAnomalyWithSameIdempotencyKeyIsIdempotentReplay() {
        AccountResponse acc = newFundedWallet(9_000L);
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
    }
}
