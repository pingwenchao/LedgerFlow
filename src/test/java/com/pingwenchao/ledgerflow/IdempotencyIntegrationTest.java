package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pingwenchao.ledgerflow.controller.LedgerController;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.RefundRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.exception.IdempotencyConflictException;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.MicroBillingService;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * 14 Global Idempotency, Conflict Fingerprinting & 50-Thread Same-Key Race Integration Tests.
 */
class IdempotencyIntegrationTest extends AbstractIntegrationTest {

    @Autowired
    private LedgerCoreService ledgerService;

    @Autowired
    private MicroBillingService microBillingService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private TestRestTemplate restTemplate;

    private AccountResponse newWallet() {
        return ledgerService.createAccount(
                new CreateAccountRequest("IDEM_" + UUID.randomUUID(), "TENANT_A", "CNY"));
    }

    @Test
    void test01_depositSequentialIdempotentReplayReturnsExactSnapshotWithoutDoubleCrediting() {
        AccountResponse acc = newWallet();
        String key = "idem-dep-" + UUID.randomUUID();

        TransactionResponse first = ledgerService.deposit(key, new DepositRequest(acc.id(), 10_000L, "REF1"));
        TransactionResponse second = ledgerService.deposit(key, new DepositRequest(acc.id(), 10_000L, "REF1"));

        assertThat(first.idempotentReplay()).isFalse();
        assertThat(second.idempotentReplay()).isTrue();
        assertThat(second.txNo()).isEqualTo(first.txNo());
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(10_000L);
    }

    @Test
    void test02_holdSequentialIdempotentReplayReturnsSameHoldNo() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 20_000L, null));

        String key = "idem-hold-" + UUID.randomUUID();
        HoldResponse h1 = ledgerService.createHold(key, new CreateHoldRequest(acc.id(), 8_000L, 600L, null));
        HoldResponse h2 = ledgerService.createHold(key, new CreateHoldRequest(acc.id(), 8_000L, 600L, null));

        assertThat(h1.idempotentReplay()).isFalse();
        assertThat(h2.idempotentReplay()).isTrue();
        assertThat(h2.holdNo()).isEqualTo(h1.holdNo());
        assertThat(ledgerService.getAccount(acc.id()).frozenBalance()).isEqualTo(8_000L);
    }

    @Test
    void test03_captureSequentialIdempotentReplayDoesNotThrowStateConflict() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 20_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 10_000L, 600L, null));

        String key = "idem-cap-" + UUID.randomUUID();
        HoldResponse c1 = ledgerService.captureHold(hold.holdNo(), key, new CaptureHoldRequest(7_000L));
        HoldResponse c2 = ledgerService.captureHold(hold.holdNo(), key, new CaptureHoldRequest(7_000L));

        assertThat(c1.idempotentReplay()).isFalse();
        assertThat(c2.idempotentReplay()).isTrue();
        assertThat(c2.txNo()).isEqualTo(c1.txNo());
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(13_000L);
    }

    @Test
    void test04_releaseSequentialIdempotentReplayIsSafe() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 15_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 5_000L, 600L, null));

        String key = "idem-rel-" + UUID.randomUUID();
        HoldResponse r1 = ledgerService.releaseHold(hold.holdNo(), key);
        HoldResponse r2 = ledgerService.releaseHold(hold.holdNo(), key);

        assertThat(r1.idempotentReplay()).isFalse();
        assertThat(r2.idempotentReplay()).isTrue();
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(15_000L);
    }

    @Test
    void test05_refundSequentialIdempotentReplayRefundsOnlyOnce() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 15_000L, null));
        TransactionResponse charge = ledgerService.directCharge(
                UUID.randomUUID().toString(), new DirectChargeRequest(acc.id(), 10_000L, null));

        String key = "idem-ref-" + UUID.randomUUID();
        TransactionResponse ref1 = ledgerService.refund(key, new RefundRequest(charge.txNo(), 4_000L, "r"));
        TransactionResponse ref2 = ledgerService.refund(key, new RefundRequest(charge.txNo(), 4_000L, "r"));

        assertThat(ref1.idempotentReplay()).isFalse();
        assertThat(ref2.idempotentReplay()).isTrue();
        assertThat(ref2.txNo()).isEqualTo(ref1.txNo());
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(9_000L);
    }

    @Test
    void test06_directChargeSequentialIdempotentReplayDebitsOnlyOnce() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 20_000L, null));

        String key = "idem-chg-" + UUID.randomUUID();
        TransactionResponse t1 = ledgerService.directCharge(key, new DirectChargeRequest(acc.id(), 6_000L, null));
        TransactionResponse t2 = ledgerService.directCharge(key, new DirectChargeRequest(acc.id(), 6_000L, null));

        assertThat(t1.txNo()).isEqualTo(t2.txNo());
        assertThat(t2.idempotentReplay()).isTrue();
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(14_000L);
    }

    @Test
    void test07_fiftyThreadsConcurrentSameIdempotencyKeyDepositCreditsExactlyOnce() throws Exception {
        AccountResponse acc = newWallet();
        String sharedKey = "idem-race-dep-" + UUID.randomUUID();
        int threads = 50;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        Set<String> observedTxNos = ConcurrentHashMap.newKeySet();
        List<Future<TransactionResponse>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                TransactionResponse r = ledgerService.deposit(
                        sharedKey, new DepositRequest(acc.id(), 5_000L, "RACE_DEP"));
                observedTxNos.add(r.txNo());
                return r;
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<TransactionResponse> f : futures) {
            assertThat(f.get(15, TimeUnit.SECONDS)).isNotNull();
        }
        pool.shutdown();

        assertThat(observedTxNos).hasSize(1);
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(5_000L);
    }

    @Test
    void test08_fiftyThreadsConcurrentSameIdempotencyKeyDirectChargeDebitsExactlyOnce() throws Exception {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 50_000L, null));

        String sharedKey = "idem-race-chg-" + UUID.randomUUID();
        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        Set<String> observedTxNos = ConcurrentHashMap.newKeySet();
        List<Future<TransactionResponse>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                TransactionResponse r = ledgerService.directCharge(
                        sharedKey, new DirectChargeRequest(acc.id(), 5_000L, "RACE_CHG"));
                observedTxNos.add(r.txNo());
                return r;
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<TransactionResponse> f : futures) {
            assertThat(f.get(15, TimeUnit.SECONDS)).isNotNull();
        }
        pool.shutdown();

        assertThat(observedTxNos).hasSize(1);
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(45_000L);
    }

    @Test
    void test09_sameIdempotencyKeyAcrossDifferentAccountsIsProperlyScopedPerAccount() {
        AccountResponse acc1 = newWallet();
        AccountResponse acc2 = newWallet();
        String sameKey = "client-fixed-key-" + UUID.randomUUID();

        TransactionResponse r1 = ledgerService.deposit(sameKey, new DepositRequest(acc1.id(), 3_000L, null));
        TransactionResponse r2 = ledgerService.deposit(sameKey, new DepositRequest(acc2.id(), 7_000L, null));

        assertThat(r1.txNo()).isNotEqualTo(r2.txNo());
        assertThat(ledgerService.getAccount(acc1.id()).availableBalance()).isEqualTo(3_000L);
        assertThat(ledgerService.getAccount(acc2.id()).availableBalance()).isEqualTo(7_000L);
    }

    @Test
    void test10_missingOrBlankIdempotencyKeyHeaderReturnsHttp400BadRequest() {
        AccountResponse acc = newWallet();

        // Missing header
        HttpHeaders noKeyHeaders = new HttpHeaders();
        noKeyHeaders.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> missingResp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(new DepositRequest(acc.id(), 1_000L, null), noKeyHeaders),
                String.class);
        assertThat(missingResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        // Blank header
        HttpHeaders blankHeaders = new HttpHeaders();
        blankHeaders.setContentType(MediaType.APPLICATION_JSON);
        blankHeaders.set(LedgerController.IDEMPOTENCY_HEADER, "   ");
        ResponseEntity<String> blankResp = restTemplate.postForEntity(
                "/api/v1/deposits",
                new HttpEntity<>(new DepositRequest(acc.id(), 1_000L, null), blankHeaders),
                String.class);
        assertThat(blankResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void test11_sameIdempotencyKeyWithDifferentAmountThrows409Conflict() {
        AccountResponse acc = newWallet();
        String key = "idem-conflict-amt-" + UUID.randomUUID();

        ledgerService.deposit(key, new DepositRequest(acc.id(), 10_000L, "REF_A"));

        assertThatThrownBy(() -> ledgerService.deposit(key, new DepositRequest(acc.id(), 50_000L, "REF_A")))
                .isInstanceOf(IdempotencyConflictException.class)
                .satisfies(ex -> assertThat(((IdempotencyConflictException) ex).getStatus())
                        .isEqualTo(HttpStatus.CONFLICT));
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(10_000L);
    }

    @Test
    void test12_sameIdempotencyKeyReusedAcrossDifferentEndpointsThrows409ConflictNot500() {
        AccountResponse acc = newWallet();
        String key = "idem-cross-ep-" + UUID.randomUUID();

        ledgerService.deposit(key, new DepositRequest(acc.id(), 20_000L, "DEP"));

        assertThatThrownBy(() -> ledgerService.createHold(
                key, new CreateHoldRequest(acc.id(), 5_000L, 600L, "HLD")))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThatThrownBy(() -> ledgerService.directCharge(
                key, new DirectChargeRequest(acc.id(), 5_000L, "CHG")))
                .isInstanceOf(IdempotencyConflictException.class);
    }

    @Test
    void test13_microChargeIdempotencyConflictThrows409AndValidReplayReturnsOriginalAmount() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        String key = "idem-mch-hash-" + UUID.randomUUID();

        MicroChargeResponse first = microBillingService.chargeMicro(
                key, new MicroChargeRequest(acc.id(), 450L, "CALL_1"));
        assertThat(first.amount()).isEqualTo(450L);
        assertThat(first.idempotentReplay()).isFalse();

        // Same key with DIFFERENT amount must fail with 409 Conflict (not silently return fake amount!)
        assertThatThrownBy(() -> microBillingService.chargeMicro(
                key, new MicroChargeRequest(acc.id(), 9_000L, "CALL_1")))
                .isInstanceOf(IdempotencyConflictException.class);

        // Same key with IDENTICAL payload replays cleanly with original charged amount
        MicroChargeResponse replay = microBillingService.chargeMicro(
                key, new MicroChargeRequest(acc.id(), 450L, "CALL_1"));
        assertThat(replay.idempotentReplay()).isTrue();
        assertThat(replay.txNo()).isEqualTo(first.txNo());
        assertThat(replay.amount()).isEqualTo(450L);

        // Wait for Kafka persistence, evict Redis, and verify MySQL fallback ALSO rejects mismatched amount with 409
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(9_550L));
        redisTemplate.delete(List.of(
                RedisBalanceCacheService.balanceKey(acc.id()),
                RedisBalanceCacheService.idempotencyKey(acc.id(), key)));

        assertThatThrownBy(() -> microBillingService.chargeMicro(
                key, new MicroChargeRequest(acc.id(), 9_000L, "CALL_1")))
                .isInstanceOf(IdempotencyConflictException.class);
        MicroChargeResponse dbReplay = microBillingService.chargeMicro(
                key, new MicroChargeRequest(acc.id(), 450L, "CALL_1"));
        assertThat(dbReplay.idempotentReplay()).isTrue();
        assertThat(dbReplay.amount()).isEqualTo(450L);
    }

    @Test
    void test14_createHoldWithSameIdempotencyKeyAndDifferentTtlThrows409Conflict() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        String key = "idem-hold-ttl-" + UUID.randomUUID();

        HoldResponse first = ledgerService.createHold(
                key, new CreateHoldRequest(acc.id(), 3_000L, 600L, "TTL_CHK"));
        assertThat(first.idempotentReplay()).isFalse();

        // Identical TTL replays cleanly
        HoldResponse replay = ledgerService.createHold(
                key, new CreateHoldRequest(acc.id(), 3_000L, 600L, "TTL_CHK"));
        assertThat(replay.idempotentReplay()).isTrue();
        assertThat(replay.holdNo()).isEqualTo(first.holdNo());

        // Different TTL with identical key, amount & referenceId MUST return 409 Conflict
        assertThatThrownBy(() -> ledgerService.createHold(
                key, new CreateHoldRequest(acc.id(), 3_000L, 1200L, "TTL_CHK")))
                .isInstanceOf(IdempotencyConflictException.class)
                .satisfies(ex -> assertThat(((IdempotencyConflictException) ex).getStatus())
                        .isEqualTo(HttpStatus.CONFLICT));
    }
}
