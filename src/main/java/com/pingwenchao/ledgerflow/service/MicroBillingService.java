package com.pingwenchao.ledgerflow.service;

import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.config.LedgerProperties;
import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AccountType;
import com.pingwenchao.ledgerflow.domain.LedgerTransaction;
import com.pingwenchao.ledgerflow.domain.TxType;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeResponse;
import com.pingwenchao.ledgerflow.dto.MicroChargeEvent;
import com.pingwenchao.ledgerflow.exception.IdempotencyConflictException;
import com.pingwenchao.ledgerflow.exception.InsufficientFundsException;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.exception.UpstreamBrokerException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService.PreDeductResult;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
        try {
            LedgerCoreService.validatePositiveAmount(req.amount());
            String idem = LedgerCoreService.normalizeIdempotencyKey(idempotencyKey);
            String candidateTxNo = LedgerCoreService.generateNo("MCH");
            String requestHash = LedgerCoreService.computeRequestHash(
                    "MICRO_CHARGE", req.accountId(), req.amount(), req.referenceId());

            PreDeductResult result = redisCache.preDeduct(
                    req.accountId(), idem, req.amount(), candidateTxNo, requestHash);

            // Cache miss -> validate active USER_WALLET, check DB idempotency first, warm Redis, and retry once
            if (result.code() == RedisBalanceCacheService.CODE_CACHE_MISS) {
                Account account = accountRepository.findById(req.accountId())
                        .orElseThrow(() -> new ResourceNotFoundException("Account not found: " + req.accountId()));
                if (account.getAccountType() != AccountType.USER_WALLET) {
                    throw new InvalidStateTransitionException(
                            "System account " + req.accountId() + " (" + account.getAccountType()
                                    + ") cannot be accessed via public billing API");
                }
                if (!"ACTIVE".equalsIgnoreCase(account.getStatus())) {
                    throw new InvalidStateTransitionException("Account " + req.accountId() + " is not ACTIVE");
                }

                Optional<LedgerTransaction> existingDbTx =
                        txRepository.findByAccountIdAndIdempotencyKey(req.accountId(), idem);
                if (existingDbTx.isPresent()) {
                    LedgerTransaction dbTx = existingDbTx.get();
                    if (dbTx.getTxType() != TxType.MICRO_CHARGE) {
                        throw new IdempotencyConflictException(
                                "Idempotency-Key '" + idem + "' was already used for " + dbTx.getTxType()
                                        + " and cannot be reused for MICRO_CHARGE");
                    }
                    if (dbTx.getRequestHash() != null && !dbTx.getRequestHash().equals(requestHash)) {
                        throw new IdempotencyConflictException(
                                "Idempotency-Key '" + idem + "' was already used with a different request payload");
                    }
                    metrics.recordIdempotentHit();
                    redisCache.warmBalanceIfAbsent(account.getId(), account.getAvailableBalance());
                    return new MicroChargeResponse(
                            dbTx.getTxNo(),
                            req.accountId(),
                            idem,
                            dbTx.getAmount(),
                            account.getAvailableBalance(),
                            "POSTED",
                            true);
                }

                redisCache.warmBalanceIfAbsent(account.getId(), account.getAvailableBalance());
                result = redisCache.preDeduct(req.accountId(), idem, req.amount(), candidateTxNo, requestHash);
            }

            if (result.code() == RedisBalanceCacheService.CODE_DUPLICATE) {
                if (result.storedHash() != null && !result.storedHash().isEmpty()
                        && !result.storedHash().equals(requestHash)) {
                    throw new IdempotencyConflictException(
                            "Idempotency-Key '" + idem + "' was already used with a different request payload");
                }
                // Ambiguous timeout recovery path: the initial Kafka send timed out so Redis kept the
                // deduction and tagged idemKey as UNCERTAIN. Safely re-publish the exact same txNo to
                // Kafka (BatchLedgerConsumer deduplicates by (account_id, idempotency_key) if attempt 1
                // actually landed on broker) and promote idemKey upon ack without double-deducting Redis!
                if (result.uncertain()) {
                    MicroChargeEvent retryEvent = new MicroChargeEvent(
                            result.txNo(),
                            req.accountId(),
                            idem,
                            result.storedAmount(),
                            req.referenceId(),
                            Instant.now());
                    try {
                        publishToKafka(retryEvent);
                        try {
                            redisCache.promoteUncertainIdem(
                                    req.accountId(), idem, result.txNo(), result.storedAmount(), requestHash);
                        } catch (Exception redisEx) {
                            log.warn("Failed to promote UNCERTAIN idemKey for tx {} after Kafka ack: {}",
                                    result.txNo(), redisEx.getMessage());
                            metrics.recordRedisSyncError();
                        }
                        metrics.recordMicroChargeSuccess();
                        return new MicroChargeResponse(
                                result.txNo(),
                                req.accountId(),
                                idem,
                                result.storedAmount(),
                                result.remainingBalance(),
                                "ACCEPTED",
                                false);
                    } catch (Exception ex) {
                        if (ex instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }
                        // Never blindly roll back Redis once in UNCERTAIN state (attempt 1 may have reached Kafka);
                        // keep UNCERTAIN so a subsequent retry recovers or 2-pass CAS recon heals Redis.
                        log.warn("Kafka retry publish failed for UNCERTAIN tx {}; keeping UNCERTAIN state: {}",
                                result.txNo(), ex.getMessage());
                        throw new UpstreamBrokerException(
                                "Billing event broker unavailable; previous attempt status uncertain, safe to retry with same Idempotency-Key");
                    }
                }
                metrics.recordIdempotentHit();
                return new MicroChargeResponse(
                        result.txNo(),
                        req.accountId(),
                        idem,
                        result.storedAmount(),
                        result.remainingBalance(),
                        "ACCEPTED",
                        true);
            }

            if (result.code() == RedisBalanceCacheService.CODE_INSUFFICIENT) {
                metrics.recordInsufficientFunds();
                throw new InsufficientFundsException(
                        "Insufficient cached balance: " + result.remainingBalance() + " < " + req.amount());
            }

            if (result.code() != RedisBalanceCacheService.CODE_SUCCESS) {
                throw new UpstreamBrokerException(
                        "Balance cache state transient miss (code=" + result.code()
                                + "); safe to retry with same Idempotency-Key");
            }

            // Publish asynchronously-batched persistence event to Kafka with bounded broker ack guarantee:
            // - Definite failure (non-timeout) -> immediate atomic Lua rollback + 503.
            // - Ambiguous timeout -> preserve Redis deduction, mark idemKey UNCERTAIN + 503 for safe retry!
            MicroChargeEvent event = new MicroChargeEvent(
                    result.txNo(),
                    req.accountId(),
                    idem,
                    req.amount(),
                    req.referenceId(),
                    Instant.now());

            try {
                publishToKafka(event);
                metrics.recordMicroChargeSuccess();
                return new MicroChargeResponse(
                        result.txNo(),
                        req.accountId(),
                        idem,
                        req.amount(),
                        result.remainingBalance(),
                        "ACCEPTED",
                        false);
            } catch (Exception ex) {
                if (ex instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (isAmbiguousTimeout(ex)) {
                    log.warn("Kafka publish timed out (ambiguous ack) for tx {}; marking UNCERTAIN without rolling back Redis: {}",
                            result.txNo(), ex.getMessage());
                    try {
                        redisCache.markIdemUncertain(req.accountId(), idem, result.txNo(), req.amount(), requestHash);
                    } catch (Exception redisEx) {
                        log.error("Failed to mark UNCERTAIN state in Redis for tx {}: {}",
                                result.txNo(), redisEx.getMessage());
                        metrics.recordRedisSyncError();
                    }
                    throw new UpstreamBrokerException(
                            "Billing event broker ack timed out; transaction status uncertain, safe to retry with same Idempotency-Key");
                }
                log.error("Kafka publish failed for tx {}; rolling back Redis pre-deduction: {}",
                        result.txNo(), ex.getMessage());
                redisCache.rollbackPreDeduct(req.accountId(), idem, req.amount(), result.txNo(), requestHash);
                metrics.recordMicroChargeRollback();
                throw new UpstreamBrokerException(
                        "Billing event broker temporarily unavailable; balance restored, safe to retry with same Idempotency-Key");
            }
        } finally {
            metrics.recordMicroChargeLatency(System.nanoTime() - startNanos);
        }
    }

    private static boolean isAmbiguousTimeout(Throwable ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof TimeoutException
                    || cur instanceof org.apache.kafka.common.errors.TimeoutException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    protected void publishToKafka(MicroChargeEvent event) throws Exception {
        kafkaTemplate.send(
                        props.getKafka().getMicroChargeTopic(),
                        String.valueOf(event.accountId()),
                        event)
                .get(props.getKafka().getSendTimeoutMs(), TimeUnit.MILLISECONDS);
    }
}
