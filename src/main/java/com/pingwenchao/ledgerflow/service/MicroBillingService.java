package com.pingwenchao.ledgerflow.service;

import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.config.LedgerProperties;
import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.LedgerTransaction;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeResponse;
import com.pingwenchao.ledgerflow.dto.MicroChargeEvent;
import com.pingwenchao.ledgerflow.exception.InsufficientFundsException;
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.exception.UpstreamBrokerException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService.PreDeductResult;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class MicroBillingService {

    private static final Logger log = LoggerFactory.getLogger(MicroBillingService.class);

    private final RedisBalanceCacheService redisCache;
    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final LedgerProperties props;
    private final LedgerMetrics metrics;

    public MicroBillingService(
            RedisBalanceCacheService redisCache,
            AccountRepository accountRepository,
            LedgerTransactionRepository txRepository,
            KafkaTemplate<String, Object> kafkaTemplate,
            LedgerProperties props,
            LedgerMetrics metrics) {
        this.redisCache = redisCache;
        this.accountRepository = accountRepository;
        this.txRepository = txRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
        this.metrics = metrics;
    }

    public MicroChargeResponse chargeMicro(String idempotencyKey, MicroChargeRequest req) {
        long startNanos = System.nanoTime();
        LedgerCoreService.validatePositiveAmount(req.amount());
        String idem = LedgerCoreService.normalizeIdempotencyKey(idempotencyKey);
        String candidateTxNo = LedgerCoreService.generateNo("MCH");

        PreDeductResult result = redisCache.preDeduct(req.accountId(), idem, req.amount(), candidateTxNo);

        // Cache miss -> load DB available balance (and check DB idempotency first!), warm Redis, and retry once
        if (result.code() == RedisBalanceCacheService.CODE_CACHE_MISS) {
            Account account = accountRepository.findById(req.accountId())
                    .orElseThrow(() -> new ResourceNotFoundException("Account not found: " + req.accountId()));

            Optional<LedgerTransaction> existingDbTx =
                    txRepository.findByAccountIdAndIdempotencyKey(req.accountId(), idem);
            if (existingDbTx.isPresent()) {
                metrics.recordIdempotentHit();
                redisCache.warmBalanceIfAbsent(account.getId(), account.getAvailableBalance());
                return new MicroChargeResponse(
                        existingDbTx.get().getTxNo(),
                        req.accountId(),
                        idem,
                        existingDbTx.get().getAmount(),
                        account.getAvailableBalance(),
                        "POSTED",
                        true);
            }

            redisCache.warmBalanceIfAbsent(account.getId(), account.getAvailableBalance());
            result = redisCache.preDeduct(req.accountId(), idem, req.amount(), candidateTxNo);
        }

        if (result.code() == RedisBalanceCacheService.CODE_DUPLICATE) {
            metrics.recordIdempotentHit();
            return new MicroChargeResponse(
                    result.txNo(),
                    req.accountId(),
                    idem,
                    req.amount(),
                    result.remainingBalance(),
                    "ACCEPTED",
                    true);
        }

        if (result.code() == RedisBalanceCacheService.CODE_INSUFFICIENT) {
            metrics.recordInsufficientFunds();
            throw new InsufficientFundsException(
                    "Insufficient cached balance: " + result.remainingBalance() + " < " + req.amount());
        }

        // Publish asynchronously-batched persistence event to Kafka with 2s broker ack guarantee;
        // on failure, immediately execute compensating Lua rollback so 0 funds are lost!
        MicroChargeEvent event = new MicroChargeEvent(
                result.txNo(),
                req.accountId(),
                idem,
                req.amount(),
                req.referenceId(),
                Instant.now());

        try {
            publishToKafka(event);
            metrics.recordMicroChargeSuccess(System.nanoTime() - startNanos);
            return new MicroChargeResponse(
                    result.txNo(),
                    req.accountId(),
                    idem,
                    req.amount(),
                    result.remainingBalance(),
                    "ACCEPTED",
                    false);
        } catch (Exception ex) {
            log.error("Kafka publish failed for tx {}; rolling back Redis pre-deduction: {}",
                    result.txNo(), ex.getMessage());
            redisCache.rollbackPreDeduct(req.accountId(), idem, req.amount(), result.txNo());
            metrics.recordMicroChargeRollback();
            throw new UpstreamBrokerException(
                    "Billing event broker temporarily unavailable; balance restored, safe to retry with same Idempotency-Key");
        }
    }

    protected void publishToKafka(MicroChargeEvent event) throws Exception {
        kafkaTemplate.send(
                        props.getKafka().getMicroChargeTopic(),
                        String.valueOf(event.accountId()),
                        event)
                .whenComplete((sendRes, ex) -> {
                    if (ex != null) {
                        log.error("Async Kafka broker ack failed for tx {}; executing compensating Lua rollback: {}",
                                event.txNo(), ex.getMessage());
                        redisCache.rollbackPreDeduct(
                                event.accountId(), event.idempotencyKey(), event.amount(), event.txNo());
                        metrics.recordMicroChargeRollback();
                    }
                });
    }
}
