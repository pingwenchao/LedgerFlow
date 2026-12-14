package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.config.LedgerProperties;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.ReconciliationReportResponse;
import com.pingwenchao.ledgerflow.dto.MicroChargeEvent;
import com.pingwenchao.ledgerflow.exception.IdempotencyConflictException;
import com.pingwenchao.ledgerflow.exception.InsufficientFundsException;
import com.pingwenchao.ledgerflow.exception.UpstreamBrokerException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.service.BatchLedgerConsumer;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.MicroBillingService;
import com.pingwenchao.ledgerflow.service.ReconciliationService;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;

/**
 * 18 Redis Lua Atomic Pre-Deduction + Cross-Path Isolation + Sync Kafka Ack + Timeout Uncertainty + Poison/Underflow DLQ Tests.
 */
class HotAccountKafkaFlowTest extends AbstractIntegrationTest {

    @Autowired
    private LedgerCoreService ledgerService;

    @Autowired
    private MicroBillingService microBillingService;

    @Autowired
    private BatchLedgerConsumer batchLedgerConsumer;

    @Autowired
    private ReconciliationService reconciliationService;

    @Autowired
    private RedisBalanceCacheService redisCache;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private LedgerTransactionRepository txRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private LedgerProperties props;

    @Autowired
    private LedgerMetrics metrics;

    private AccountResponse fundedHotWallet(long cents) {
        AccountResponse acc = ledgerService.createAccount(
                new CreateAccountRequest("HOT_" + UUID.randomUUID(), "TENANT_HOT", "CNY"));
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), cents, "INIT"));
        return ledgerService.getAccount(acc.id());
    }

    @Test
    void test01_singleMicroChargePreDeductsInRedisAndPersistsDoubleEntryViaKafka() {
        AccountResponse acc = fundedHotWallet(10_000L);
        String idem = "mch-" + UUID.randomUUID();

        MicroChargeResponse resp = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 350L, "API_CALL_1"));

        assertThat(resp.remainingCachedBalance()).isEqualTo(9_650L);
        assertThat(resp.idempotentReplay()).isFalse();

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(9_650L);
            assertThat(txRepository.findByAccountIdAndIdempotencyKey(acc.id(), idem)).isPresent();
        });
    }

    @Test
    void test02_eightyThreadsConcurrentRedisLuaRace_Exact50AcceptedAnd30Rejected_MysqlMatchesZero()
            throws Exception {
        AccountResponse acc = fundedHotWallet(5_000L); // 50 * 100 = 5,000
        int threads = 80;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    microBillingService.chargeMicro(
                            UUID.randomUUID().toString(),
                            new MicroChargeRequest(acc.id(), 100L, null));
                    accepted.incrementAndGet();
                } catch (InsufficientFundsException ex) {
                    rejected.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(20, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(accepted.get()).isEqualTo(50);
        assertThat(rejected.get()).isEqualTo(30);
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("0");

        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isZero();
            ReconciliationReportResponse recon = reconciliationService.runReconciliation();
            assertThat(recon.anomalyCount()).isZero();
        });
    }

    @Test
    void test03_microChargeSequentialSameIdempotencyKeyHitsRedisIdempotencyWithoutDoubleDeducting() {
        AccountResponse acc = fundedHotWallet(2_000L);
        String idem = "mch-dup-" + UUID.randomUUID();

        MicroChargeResponse r1 = microBillingService.chargeMicro(idem, new MicroChargeRequest(acc.id(), 400L, null));
        MicroChargeResponse r2 = microBillingService.chargeMicro(idem, new MicroChargeRequest(acc.id(), 400L, null));

        assertThat(r1.idempotentReplay()).isFalse();
        assertThat(r2.idempotentReplay()).isTrue();
        assertThat(r2.txNo()).isEqualTo(r1.txNo());
        assertThat(r2.remainingCachedBalance()).isEqualTo(1_600L);

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(1_600L));
    }

    @Test
    void test04_fortyThreadsConcurrentSameIdempotencyKeyMicroChargeDeductsOnce() throws Exception {
        AccountResponse acc = fundedHotWallet(3_000L);
        String sharedKey = "mch-race-" + UUID.randomUUID();
        int threads = 40;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<MicroChargeResponse>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return microBillingService.chargeMicro(sharedKey, new MicroChargeRequest(acc.id(), 500L, null));
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<MicroChargeResponse> f : futures) {
            assertThat(f.get(15, TimeUnit.SECONDS)).isNotNull();
        }
        pool.shutdown();

        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("2500");
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(2_500L));
    }

    @Test
    void test05_cacheMissAutomaticallyWarmsFromMysqlAndCompletesMicroCharge() {
        AccountResponse acc = fundedHotWallet(4_000L);
        // Simulate Redis cache eviction
        redisTemplate.delete(RedisBalanceCacheService.balanceKey(acc.id()));

        String idem = "mch-warm-" + UUID.randomUUID();
        MicroChargeResponse resp = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 600L, null));

        assertThat(resp.remainingCachedBalance()).isEqualTo(3_400L);
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(3_400L));
    }

    @Test
    void test06_cacheEvictedRetryWithAlreadyPersistedIdempotencyKeyHitsMysqlFallbackWithoutRecharging() {
        AccountResponse acc = fundedHotWallet(5_000L);
        String idem = "mch-persisted-" + UUID.randomUUID();
        microBillingService.chargeMicro(idem, new MicroChargeRequest(acc.id(), 1_000L, null));

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(4_000L));

        // Evict BOTH Redis balance key and Redis idempotency key to simulate TTL expiry
        redisTemplate.delete(List.of(
                RedisBalanceCacheService.balanceKey(acc.id()),
                RedisBalanceCacheService.idempotencyKey(acc.id(), idem)));

        MicroChargeResponse replay = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_000L, null));
        assertThat(replay.idempotentReplay()).isTrue();
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(4_000L);
    }

    @Test
    void test07_duplicateKafkaEventDeliveryToBatchConsumerIsIdempotentInMysql() {
        AccountResponse acc = fundedHotWallet(5_000L);
        String idem = "mch-dup-kafka-" + UUID.randomUUID();
        MicroChargeEvent event = new MicroChargeEvent(
                LedgerCoreService.generateNo("MCH"),
                acc.id(),
                idem,
                700L,
                "DUP_TEST",
                Instant.now());

        // Deliver the exact same event twice in one batch and once in a subsequent batch
        batchLedgerConsumer.consumeBatch(List.of(event, event));
        batchLedgerConsumer.consumeBatch(List.of(event));

        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(4_300L);
    }

    @Test
    void test08_interleavedMultiAccountConcurrentBatchConsumptionOrderedLockingPreventsDeadlocks()
            throws Exception {
        AccountResponse a1 = fundedHotWallet(10_000L);
        AccountResponse a2 = fundedHotWallet(10_000L);
        AccountResponse a3 = fundedHotWallet(10_000L);

        ExecutorService pool = Executors.newFixedThreadPool(6);
        List<Future<?>> futures = new ArrayList<>();
        for (int b = 0; b < 6; b++) {
            List<MicroChargeEvent> batch = new ArrayList<>(List.of(
                    new MicroChargeEvent(LedgerCoreService.generateNo("MCH"), a3.id(), UUID.randomUUID().toString(), 100L, null, Instant.now()),
                    new MicroChargeEvent(LedgerCoreService.generateNo("MCH"), a1.id(), UUID.randomUUID().toString(), 100L, null, Instant.now()),
                    new MicroChargeEvent(LedgerCoreService.generateNo("MCH"), a2.id(), UUID.randomUUID().toString(), 100L, null, Instant.now())));
            if (b % 2 == 1) {
                Collections.reverse(batch);
            }
            futures.add(pool.submit(() -> batchLedgerConsumer.consumeBatch(batch)));
        }
        for (Future<?> f : futures) {
            f.get(15, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(ledgerService.getAccount(a1.id()).availableBalance()).isEqualTo(9_400L);
        assertThat(ledgerService.getAccount(a2.id()).availableBalance()).isEqualTo(9_400L);
        assertThat(ledgerService.getAccount(a3.id()).availableBalance()).isEqualTo(9_400L);
    }

    @Test
    void test09_kafkaPublishFailureTriggersRollbackLuaRestoringRedisBalanceAndAllowingCleanRetry() {
        AccountResponse acc = fundedHotWallet(3_000L);
        String idem = "mch-failover-" + UUID.randomUUID();

        // Subclass overriding publishToKafka to simulate broker outage right after Redis Lua deduction
        MicroBillingService failingService = new MicroBillingService(
                redisCache, accountRepository, txRepository, kafkaTemplate, props, metrics) {
            @Override
            protected void publishToKafka(MicroChargeEvent event) {
                throw new RuntimeException("Simulated Kafka broker timeout");
            }
        };

        assertThatThrownBy(() -> failingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_200L, null)))
                .isInstanceOf(UpstreamBrokerException.class);

        // Verify Redis balance was atomically restored to 3,000 and idempotency key cleared!
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("3000");
        assertThat(redisTemplate.hasKey(RedisBalanceCacheService.idempotencyKey(acc.id(), idem)))
                .isFalse();

        // Now retry with the exact same Idempotency-Key on healthy service -> succeeds cleanly!
        MicroChargeResponse recovered = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_200L, null));
        assertThat(recovered.idempotentReplay()).isFalse();
        assertThat(recovered.remainingCachedBalance()).isEqualTo(1_800L);

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(1_800L));
    }

    @Test
    void test10_poisonKafkaEventRetriesThreeTimesAndRoutesToDlqTopic() throws Exception {
        AccountResponse acc = fundedHotWallet(2_000L);
        String poisonTxNo = LedgerCoreService.generateNo("POISON");
        // Non-positive amount triggers deterministic poison rejection without test-only schema fields
        MicroChargeEvent poison = new MicroChargeEvent(
                poisonTxNo,
                acc.id(),
                "poison-" + UUID.randomUUID(),
                -100L,
                "BAD",
                Instant.now());

        kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), String.valueOf(acc.id()), poison)
                .get(5, TimeUnit.SECONDS);

        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlq-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> dlqConsumer =
                new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            dlqConsumer.subscribe(List.of(props.getKafka().getMicroChargeDlqTopic()));

            Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                ConsumerRecords<String, String> records = dlqConsumer.poll(Duration.ofMillis(500));
                List<String> payloads = new ArrayList<>();
                records.forEach(r -> payloads.add(r.value()));
                assertThat(payloads).anyMatch(v -> v != null && v.contains(poisonTxNo));
            });
        }
    }

    @Test
    void test11_depositAfterRedisEvictionDoesNotResetExistingBalanceToZero() {
        AccountResponse acc = fundedHotWallet(10_000L);
        // Simulate Redis cache eviction / TTL expiry
        redisTemplate.delete(RedisBalanceCacheService.balanceKey(acc.id()));

        // Deposit 500 while Redis key is absent -> must NOT create a phantom 500-cent balance!
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 500L, "POST_EVICT"));
        assertThat(redisTemplate.hasKey(RedisBalanceCacheService.balanceKey(acc.id()))).isFalse();

        // Next micro-charge warms from MySQL (10,500) and deducts 300 -> 10,200
        MicroChargeResponse resp = microBillingService.chargeMicro(
                "mch-post-evict-" + UUID.randomUUID(),
                new MicroChargeRequest(acc.id(), 300L, null));
        assertThat(resp.remainingCachedBalance()).isEqualTo(10_200L);

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(10_200L));
    }

    @Test
    void test12_definiteAsyncKafkaBrokerFailureSynchronouslyRollsBackRedisAndThrows503() {
        AccountResponse acc = fundedHotWallet(4_000L);
        String idem = "mch-async-fail-" + UUID.randomUUID();

        // Exercise the REAL publishToKafka(.get(timeout)) path with a definite non-timeout broker failure
        KafkaTemplate<String, Object> failingTemplate = new KafkaTemplate<>(kafkaTemplate.getProducerFactory()) {
            @Override
            public CompletableFuture<SendResult<String, Object>> send(String topic, String key, Object data) {
                return CompletableFuture.failedFuture(new IllegalStateException("Simulated definite broker rejection"));
            }
        };
        MicroBillingService serviceWithFailingBroker = new MicroBillingService(
                redisCache, accountRepository, txRepository, failingTemplate, props, metrics);

        assertThatThrownBy(() -> serviceWithFailingBroker.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_500L, null)))
                .isInstanceOf(UpstreamBrokerException.class);

        // Redis balance must be synchronously restored to 4,000 and idempotency key deleted before returning 503
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("4000");
        assertThat(redisTemplate.hasKey(RedisBalanceCacheService.idempotencyKey(acc.id(), idem)))
                .isFalse();
    }

    @Test
    void test13_poisonRecordMixedWithHealthySiblingsOnlyRoutesPoisonToDlqWithoutDroppingSiblings()
            throws Exception {
        AccountResponse acc = fundedHotWallet(10_000L);
        String key = String.valueOf(acc.id());

        String healthyTx1 = LedgerCoreService.generateNo("MCH");
        String poisonTx = LedgerCoreService.generateNo("POISON");
        String healthyTx2 = LedgerCoreService.generateNo("MCH");

        MicroChargeEvent ev1 = new MicroChargeEvent(
                healthyTx1, acc.id(), "sib1-" + UUID.randomUUID(), 200L, "SIB1", Instant.now());
        MicroChargeEvent bad = new MicroChargeEvent(
                poisonTx, acc.id(), "sib-bad-" + UUID.randomUUID(), 0L, "BAD", Instant.now());
        MicroChargeEvent ev2 = new MicroChargeEvent(
                healthyTx2, acc.id(), "sib2-" + UUID.randomUUID(), 300L, "SIB2", Instant.now());

        // Pause listener so [ev1, bad, ev2] deterministically accumulate on the same partition
        // and land in a SINGLE batch (exercising poisonIdx == 1 prefix commit + single-record DLQ!)
        MessageListenerContainer container = listenerRegistry.getListenerContainer(BatchLedgerConsumer.LISTENER_ID);
        assertThat(container).isNotNull();
        container.pause();
        try {
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(container::isContainerPaused);
            kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), key, ev1).get(5, TimeUnit.SECONDS);
            kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), key, bad).get(5, TimeUnit.SECONDS);
            kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), key, ev2).get(5, TimeUnit.SECONDS);
        } finally {
            container.resume();
        }

        // Both healthy siblings must persist in MySQL (10,000 - 200 - 300 = 9,500)
        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(9_500L);
            assertThat(txRepository.findByTxNo(healthyTx1)).isPresent();
            assertThat(txRepository.findByTxNo(healthyTx2)).isPresent();
            assertThat(txRepository.findByTxNo(poisonTx)).isEmpty();
        });

        // Verify ONLY the poison event landed in DLQ (and neither healthy sibling did)
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlq-isolation-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> dlqConsumer =
                new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            dlqConsumer.subscribe(List.of(props.getKafka().getMicroChargeDlqTopic()));
            List<String> payloads = new ArrayList<>();
            Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                ConsumerRecords<String, String> records = dlqConsumer.poll(Duration.ofMillis(500));
                records.forEach(r -> payloads.add(r.value()));
                assertThat(payloads).anyMatch(v -> v != null && v.contains(poisonTx));
            });
            assertThat(payloads).noneMatch(v -> v != null && (v.contains(healthyTx1) || v.contains(healthyTx2)));
        }
    }

    @Test
    void test14_crossPathDirectChargeAndHoldCannotDoubleSpendAgainstInFlightMicroCharge() {
        AccountResponse acc = fundedHotWallet(1_000L);
        MessageListenerContainer container = listenerRegistry.getListenerContainer(BatchLedgerConsumer.LISTENER_ID);
        assertThat(container).isNotNull();

        container.pause();
        try {
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(container::isContainerPaused);

            // Path B deducts 800 in Redis (in-flight in Kafka; MySQL still shows 1,000)
            MicroChargeResponse micro = microBillingService.chargeMicro(
                    "mch-inflight-" + UUID.randomUUID(), new MicroChargeRequest(acc.id(), 800L, "MCH_800"));
            assertThat(micro.remainingCachedBalance()).isEqualTo(200L);
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(1_000L);

            // Path A directCharge(800) and createHold(800) MUST be rejected via reserve_if_cached.lua!
            assertThatThrownBy(() -> ledgerService.directCharge(
                    "path-a-chg-" + UUID.randomUUID(), new DirectChargeRequest(acc.id(), 800L, "DBL_CHG")))
                    .isInstanceOf(InsufficientFundsException.class);
            assertThatThrownBy(() -> ledgerService.createHold(
                    "path-a-hld-" + UUID.randomUUID(), new CreateHoldRequest(acc.id(), 800L, 600L, "DBL_HLD")))
                    .isInstanceOf(InsufficientFundsException.class);

            // Remaining 200 CAN still be charged via Path A cleanly
            ledgerService.directCharge(
                    "path-a-ok-" + UUID.randomUUID(), new DirectChargeRequest(acc.id(), 200L, "OK_200"));
            assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                    .isEqualTo("0");
        } finally {
            container.resume();
        }

        // Once Kafka drains, MySQL and Redis both settle at exactly 0 with 0 anomalies
        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isZero();
            assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id()))).isEqualTo("0");
            assertThat(reconciliationService.runReconciliation().anomalyCount()).isZero();
        });
    }

    @Test
    void test15_concurrentCrossPathPathAAndPathBRaceZeroDoubleSpend() throws Exception {
        AccountResponse acc = fundedHotWallet(10_000L); // Exact 20 slots of 500
        int threads = 40; // 20 Path A directCharge + 20 Path B chargeMicro
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger insufficient = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            final boolean isPathB = (i % 2 == 0);
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (isPathB) {
                        microBillingService.chargeMicro(
                                UUID.randomUUID().toString(), new MicroChargeRequest(acc.id(), 500L, "RACE_B"));
                    } else {
                        ledgerService.directCharge(
                                UUID.randomUUID().toString(), new DirectChargeRequest(acc.id(), 500L, "RACE_A"));
                    }
                    succeeded.incrementAndGet();
                } catch (InsufficientFundsException ex) {
                    insufficient.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(succeeded.get()).isEqualTo(20);
        assertThat(insufficient.get()).isEqualTo(20);
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id()))).isEqualTo("0");

        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isZero();
            assertThat(reconciliationService.runReconciliation().anomalyCount()).isZero();
        });
    }

    @Test
    void test16_batchConsumerIsolatesPerRecordDbUnderflowWithoutPoisoningHealthySiblings() throws Exception {
        AccountResponse accA = fundedHotWallet(5_000L);
        AccountResponse accB = fundedHotWallet(100L); // Too low for 999_999 underflow event
        AccountResponse accC = fundedHotWallet(5_000L);

        // Route all 3 to the exact same partition key so they land in a single batch
        String sharedPartitionKey = "underflow-batch-" + UUID.randomUUID();
        String txA = LedgerCoreService.generateNo("MCH");
        String txUnderflow = LedgerCoreService.generateNo("UNDERFLOW");
        String txC = LedgerCoreService.generateNo("MCH");

        MicroChargeEvent evA = new MicroChargeEvent(
                txA, accA.id(), "uf-a-" + UUID.randomUUID(), 200L, "A", Instant.now());
        MicroChargeEvent evBad = new MicroChargeEvent(
                txUnderflow, accB.id(), "uf-b-" + UUID.randomUUID(), 999_999L, "B_UF", Instant.now());
        MicroChargeEvent evC = new MicroChargeEvent(
                txC, accC.id(), "uf-c-" + UUID.randomUUID(), 300L, "C", Instant.now());

        MessageListenerContainer container = listenerRegistry.getListenerContainer(BatchLedgerConsumer.LISTENER_ID);
        assertThat(container).isNotNull();
        container.pause();
        try {
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(container::isContainerPaused);
            kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), sharedPartitionKey, evA).get(5, TimeUnit.SECONDS);
            kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), sharedPartitionKey, evBad).get(5, TimeUnit.SECONDS);
            kafkaTemplate.send(props.getKafka().getMicroChargeTopic(), sharedPartitionKey, evC).get(5, TimeUnit.SECONDS);
        } finally {
            container.resume();
        }

        // Healthy siblings accA and accC MUST commit cleanly; accB remains untouched at 100
        Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(accA.id()).availableBalance()).isEqualTo(4_800L);
            assertThat(ledgerService.getAccount(accC.id()).availableBalance()).isEqualTo(4_700L);
            assertThat(ledgerService.getAccount(accB.id()).availableBalance()).isEqualTo(100L);
            assertThat(txRepository.findByTxNo(txA)).isPresent();
            assertThat(txRepository.findByTxNo(txC)).isPresent();
            assertThat(txRepository.findByTxNo(txUnderflow)).isEmpty();
        });

        // Verify ONLY the underflow event landed in DLQ
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlq-underflow-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (Consumer<String, String> dlqConsumer =
                new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            dlqConsumer.subscribe(List.of(props.getKafka().getMicroChargeDlqTopic()));
            List<String> payloads = new ArrayList<>();
            Awaitility.await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                ConsumerRecords<String, String> records = dlqConsumer.poll(Duration.ofMillis(500));
                records.forEach(r -> payloads.add(r.value()));
                assertThat(payloads).anyMatch(v -> v != null && v.contains(txUnderflow));
            });
            assertThat(payloads).noneMatch(v -> v != null && (v.contains(txA) || v.contains(txC)));
        }
    }

    @Test
    void test17_ambiguousKafkaTimeoutMarksUncertainPreservesRedisAndRecoversSafelyOnRetry() {
        AccountResponse acc = fundedHotWallet(4_000L);
        String idem = "mch-timeout-uncertain-" + UUID.randomUUID();

        // Attempt 1: Kafka send times out (ambiguous outcome — event may or may not have landed on broker)
        KafkaTemplate<String, Object> timingOutTemplate = new KafkaTemplate<>(kafkaTemplate.getProducerFactory()) {
            @Override
            public CompletableFuture<SendResult<String, Object>> send(String topic, String key, Object data) {
                return CompletableFuture.failedFuture(new TimeoutException("Simulated broker ack timeout"));
            }
        };
        MicroBillingService timeoutService = new MicroBillingService(
                redisCache, accountRepository, txRepository, timingOutTemplate, props, metrics);

        assertThatThrownBy(() -> timeoutService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_500L, "TIMEOUT_REF")))
                .isInstanceOf(UpstreamBrokerException.class);

        // Redis MUST NOT roll back immediately; deduction is held at 2,500 and idemKey tagged UNCERTAIN|...
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("2500");
        String storedIdem = redisTemplate.opsForValue().get(RedisBalanceCacheService.idempotencyKey(acc.id(), idem));
        assertThat(storedIdem).isNotNull().startsWith(RedisBalanceCacheService.UNCERTAIN_PREFIX);

        // Tampered amount on same key while UNCERTAIN must still return 409 IDEMPOTENCY_KEY_CONFLICT
        assertThatThrownBy(() -> microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 900L, "TIMEOUT_REF")))
                .isInstanceOf(IdempotencyConflictException.class);

        // Attempt 2: Client retries with identical Idempotency-Key & payload on healthy service ->
        // re-publishes same txNo to Kafka, promotes UNCERTAIN key, and does NOT double-deduct Redis!
        MicroChargeResponse recovered = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_500L, "TIMEOUT_REF"));
        assertThat(recovered.amount()).isEqualTo(1_500L);
        assertThat(recovered.remainingCachedBalance()).isEqualTo(2_500L);
        assertThat(redisTemplate.opsForValue().get(RedisBalanceCacheService.balanceKey(acc.id())))
                .isEqualTo("2500");
        String promotedIdem = redisTemplate.opsForValue().get(RedisBalanceCacheService.idempotencyKey(acc.id(), idem));
        assertThat(promotedIdem).isNotNull().doesNotStartWith(RedisBalanceCacheService.UNCERTAIN_PREFIX);

        // Attempt 3: Subsequent retry hits clean Redis idempotent replay with identical txNo
        MicroChargeResponse replay = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 1_500L, "TIMEOUT_REF"));
        assertThat(replay.idempotentReplay()).isTrue();
        assertThat(replay.txNo()).isEqualTo(recovered.txNo());

        // MySQL settles to exact single deduction (2,500)
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(2_500L);
            assertThat(txRepository.findByTxNo(recovered.txNo())).isPresent();
        });
    }

    @Test
    void test18_postTtlExpiredIdemReDeductionIsCompensatedInRedisAndKeysUseClusterHashTags() {
        AccountResponse acc = fundedHotWallet(5_000L);
        String idem = "mch-post-ttl-" + UUID.randomUUID();

        // Verify Redis Cluster {accountId} hash tags
        String balKey = RedisBalanceCacheService.balanceKey(acc.id());
        String idemKey = RedisBalanceCacheService.idempotencyKey(acc.id(), idem);
        assertThat(balKey).isEqualTo("ledger:bal:{" + acc.id() + "}");
        assertThat(idemKey).isEqualTo("ledger:idem:{" + acc.id() + "}:" + idem);

        // Charge 500 and wait for MySQL persistence
        MicroChargeResponse first = microBillingService.chargeMicro(
                idem, new MicroChargeRequest(acc.id(), 500L, "TTL_REF"));
        assertThat(first.remainingCachedBalance()).isEqualTo(4_500L);
        assertThat(redisTemplate.getExpire(balKey)).isPositive();

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(4_500L));

        // Simulate Redis idempotency key expiry while balance key stayed warm (e.g. >24h retry)
        redisTemplate.delete(idemKey);

        // Retry triggers a new Redis pre-deduction (4,500 -> 4,000) with a distinct txNo,
        // which BatchLedgerConsumer catches via DB unique key and compensates in Redis!
        microBillingService.chargeMicro(idem, new MicroChargeRequest(acc.id(), 500L, "TTL_REF"));

        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(4_500L);
            assertThat(redisTemplate.opsForValue().get(balKey)).isEqualTo("4500");
        });
    }
}
