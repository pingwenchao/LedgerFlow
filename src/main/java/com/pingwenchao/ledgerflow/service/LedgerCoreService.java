package com.pingwenchao.ledgerflow.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.config.LedgerProperties;
import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AccountType;
import com.pingwenchao.ledgerflow.domain.BucketType;
import com.pingwenchao.ledgerflow.domain.EntryDirection;
import com.pingwenchao.ledgerflow.domain.HoldRecord;
import com.pingwenchao.ledgerflow.domain.HoldStatus;
import com.pingwenchao.ledgerflow.domain.LedgerEntry;
import com.pingwenchao.ledgerflow.domain.LedgerTransaction;
import com.pingwenchao.ledgerflow.domain.TxType;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.RefundRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.exception.InsufficientFundsException;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.LedgerException;
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.HoldRecordRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class LedgerCoreService {

    private static final Logger log = LoggerFactory.getLogger(LedgerCoreService.class);
    public static final int SYSTEM_ACCOUNT_SHARDS = 16;

    public static String clearingAccountNoFor(Long userAccountId) {
        int shard = (int) Math.floorMod(userAccountId != null ? userAccountId : 0L, SYSTEM_ACCOUNT_SHARDS);
        return String.format("SYS_CLEARING_CNY_%02d", shard);
    }

    public static String revenueAccountNoFor(Long userAccountId) {
        int shard = (int) Math.floorMod(userAccountId != null ? userAccountId : 0L, SYSTEM_ACCOUNT_SHARDS);
        return String.format("SYS_REVENUE_CNY_%02d", shard);
    }

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final HoldRecordRepository holdRepository;
    private final RedisBalanceCacheService redisCache;
    private final LedgerMetrics metrics;
    private final LedgerProperties props;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate requiresNewTx;

    public LedgerCoreService(
            AccountRepository accountRepository,
            LedgerTransactionRepository txRepository,
            LedgerEntryRepository entryRepository,
            HoldRecordRepository holdRepository,
            RedisBalanceCacheService redisCache,
            LedgerMetrics metrics,
            LedgerProperties props,
            ObjectMapper objectMapper,
            PlatformTransactionManager txManager) {
        this.accountRepository = accountRepository;
        this.txRepository = txRepository;
        this.entryRepository = entryRepository;
        this.holdRepository = holdRepository;
        this.redisCache = redisCache;
        this.metrics = metrics;
        this.props = props;
        this.objectMapper = objectMapper;
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public AccountResponse createAccount(CreateAccountRequest req) {
        validateNotBlank(req.accountNo(), "accountNo");
        Account created = requiresNewTx.execute(status -> {
            Optional<Account> existing = accountRepository.findByAccountNo(req.accountNo().trim());
            if (existing.isPresent()) {
                return existing.get();
            }
            Account account = new Account(
                    req.accountNo().trim(),
                    req.tenantId().trim(),
                    AccountType.USER_WALLET,
                    req.currency());
            return accountRepository.saveAndFlush(account);
        });
        redisCache.initAccountBalance(created.getId(), created.getAvailableBalance());
        return toAccountResponse(created);
    }

    public AccountResponse getAccount(Long accountId) {
        Account account = accountRepository.findById(accountId)
                .orElseThrow(() -> new ResourceNotFoundException("Account not found: " + accountId));
        return toAccountResponse(account);
    }

    public TransactionResponse deposit(String idempotencyKey, DepositRequest req) {
        validatePositiveAmount(req.amount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        return executeWithCasAndIdempotency(
                req.accountId(),
                idem,
                TransactionResponse.class,
                () -> {
                    Account user = loadActiveAccount(req.accountId());
                    Account clearing = loadSystemAccount(clearingAccountNoFor(user.getId()));

                    clearing.setAvailableBalance(clearing.getAvailableBalance() - req.amount());
                    user.setAvailableBalance(user.getAvailableBalance() + req.amount());
                    accountRepository.saveAndFlush(clearing);
                    accountRepository.saveAndFlush(user);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = txRepository.saveAndFlush(new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.DEPOSIT, req.amount(), req.referenceId()));

                    // Double-entry: DEBIT SYSTEM_CLEARING (-X), CREDIT USER_WALLET (+X)
                    entryRepository.saveAll(List.of(
                            new LedgerEntry(tx.getId(), clearing.getId(), BucketType.AVAILABLE,
                                    EntryDirection.DEBIT, req.amount(), clearing.getAvailableBalance()),
                            new LedgerEntry(tx.getId(), user.getId(), BucketType.AVAILABLE,
                                    EntryDirection.CREDIT, req.amount(), user.getAvailableBalance())));

                    TransactionResponse resp = new TransactionResponse(
                            txNo,
                            user.getId(),
                            idem,
                            TxType.DEPOSIT.name(),
                            req.amount(),
                            user.getAvailableBalance(),
                            user.getFrozenBalance(),
                            "POSTED",
                            req.referenceId(),
                            false,
                            tx.getCreatedAt());
                    tx.setResponseSnapshot(toJson(resp));
                    txRepository.saveAndFlush(tx);

                    long userId = user.getId();
                    registerAfterCommit(() -> {
                        redisCache.applyDeltaIfCached(userId, req.amount());
                        metrics.recordTx(TxType.DEPOSIT.name());
                    });
                    return resp;
                });
    }

    public TransactionResponse directCharge(String idempotencyKey, DirectChargeRequest req) {
        validatePositiveAmount(req.amount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        return executeWithCasAndIdempotency(
                req.accountId(),
                idem,
                TransactionResponse.class,
                () -> {
                    Account user = loadActiveAccount(req.accountId());
                    if (user.getAvailableBalance() < req.amount()) {
                        metrics.recordInsufficientFunds();
                        throw new InsufficientFundsException(
                                "Insufficient available balance: " + user.getAvailableBalance() + " < " + req.amount());
                    }
                    Account revenue = loadSystemAccount(revenueAccountNoFor(user.getId()));

                    user.setAvailableBalance(user.getAvailableBalance() - req.amount());
                    revenue.setAvailableBalance(revenue.getAvailableBalance() + req.amount());
                    accountRepository.saveAndFlush(user);
                    accountRepository.saveAndFlush(revenue);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = txRepository.saveAndFlush(new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.CAPTURE, req.amount(), req.referenceId()));

                    // Double-entry: DEBIT USER_WALLET (-X), CREDIT PLATFORM_REVENUE (+X)
                    entryRepository.saveAll(List.of(
                            new LedgerEntry(tx.getId(), user.getId(), BucketType.AVAILABLE,
                                    EntryDirection.DEBIT, req.amount(), user.getAvailableBalance()),
                            new LedgerEntry(tx.getId(), revenue.getId(), BucketType.AVAILABLE,
                                    EntryDirection.CREDIT, req.amount(), revenue.getAvailableBalance())));

                    TransactionResponse resp = new TransactionResponse(
                            txNo,
                            user.getId(),
                            idem,
                            TxType.CAPTURE.name(),
                            req.amount(),
                            user.getAvailableBalance(),
                            user.getFrozenBalance(),
                            "POSTED",
                            req.referenceId(),
                            false,
                            tx.getCreatedAt());
                    tx.setResponseSnapshot(toJson(resp));
                    txRepository.saveAndFlush(tx);

                    long userId = user.getId();
                    registerAfterCommit(() -> {
                        redisCache.applyDeltaIfCached(userId, -req.amount());
                        metrics.recordTx(TxType.CAPTURE.name());
                    });
                    return resp;
                });
    }

    public HoldResponse createHold(String idempotencyKey, CreateHoldRequest req) {
        validatePositiveAmount(req.amount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        long ttl = (req.ttlSeconds() != null && req.ttlSeconds() > 0)
                ? req.ttlSeconds()
                : props.getHoldDefaultTtlSeconds();

        return executeWithCasAndIdempotency(
                req.accountId(),
                idem,
                HoldResponse.class,
                () -> {
                    Account user = loadActiveAccount(req.accountId());
                    if (user.getAvailableBalance() < req.amount()) {
                        metrics.recordInsufficientFunds();
                        throw new InsufficientFundsException(
                                "Insufficient available balance for hold: " + user.getAvailableBalance());
                    }

                    user.setAvailableBalance(user.getAvailableBalance() - req.amount());
                    user.setFrozenBalance(user.getFrozenBalance() + req.amount());
                    accountRepository.saveAndFlush(user);

                    String holdNo = generateNo("HLD");
                    Instant expiresAt = Instant.now().plusSeconds(ttl);
                    HoldRecord hold = holdRepository.saveAndFlush(
                            new HoldRecord(holdNo, user.getId(), req.amount(), expiresAt));

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = txRepository.saveAndFlush(new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.HOLD, req.amount(), holdNo));

                    // Double-entry internal bucket shift: DEBIT AVAILABLE (-X), CREDIT FROZEN (+X)
                    entryRepository.saveAll(List.of(
                            new LedgerEntry(tx.getId(), user.getId(), BucketType.AVAILABLE,
                                    EntryDirection.DEBIT, req.amount(), user.getAvailableBalance()),
                            new LedgerEntry(tx.getId(), user.getId(), BucketType.FROZEN,
                                    EntryDirection.CREDIT, req.amount(), user.getFrozenBalance())));

                    HoldResponse resp = new HoldResponse(
                            hold.getHoldNo(),
                            txNo,
                            user.getId(),
                            hold.getOriginalAmount(),
                            0L,
                            0L,
                            HoldStatus.ACTIVE.name(),
                            user.getAvailableBalance(),
                            user.getFrozenBalance(),
                            expiresAt,
                            false);
                    tx.setResponseSnapshot(toJson(resp));
                    txRepository.saveAndFlush(tx);

                    long userId = user.getId();
                    registerAfterCommit(() -> {
                        redisCache.applyDeltaIfCached(userId, -req.amount());
                        metrics.recordTx(TxType.HOLD.name());
                    });
                    return resp;
                });
    }

    public HoldResponse captureHold(String holdNo, String idempotencyKey, CaptureHoldRequest req) {
        validatePositiveAmount(req.captureAmount());
        String idem = normalizeIdempotencyKey(idempotencyKey);

        HoldRecord lookup = holdRepository.findByHoldNo(holdNo)
                .orElseThrow(() -> new ResourceNotFoundException("Hold not found: " + holdNo));

        return executeWithCasAndIdempotency(
                lookup.getAccountId(),
                idem,
                HoldResponse.class,
                () -> {
                    // Lock the hold row first (current read) so the ACTIVE check and the
                    // subsequent account read observe the same committed state.
                    HoldRecord hold = holdRepository.findByHoldNoForUpdate(holdNo)
                            .orElseThrow(() -> new ResourceNotFoundException("Hold not found: " + holdNo));
                    if (hold.getStatus() != HoldStatus.ACTIVE) {
                        throw new InvalidStateTransitionException(
                                "Hold " + holdNo + " cannot be captured from status " + hold.getStatus());
                    }
                    long original = hold.getOriginalAmount();
                    long captureAmt = req.captureAmount();
                    if (captureAmt > original) {
                        throw new LedgerException(
                                HttpStatus.BAD_REQUEST,
                                "CAPTURE_EXCEEDS_HOLD",
                                "Capture amount " + captureAmt + " exceeds frozen hold amount " + original);
                    }
                    long surplusRefund = original - captureAmt;

                    Account user = loadActiveAccount(hold.getAccountId());
                    if (user.getFrozenBalance() < original) {
                        throw new InvalidStateTransitionException("Corrupted frozen balance on account " + user.getId());
                    }
                    Account revenue = loadSystemAccount(revenueAccountNoFor(user.getId()));

                    user.setFrozenBalance(user.getFrozenBalance() - original);
                    if (surplusRefund > 0) {
                        user.setAvailableBalance(user.getAvailableBalance() + surplusRefund);
                    }
                    revenue.setAvailableBalance(revenue.getAvailableBalance() + captureAmt);

                    hold.setCapturedAmount(captureAmt);
                    hold.setReleasedAmount(surplusRefund);
                    hold.setStatus(HoldStatus.CAPTURED);

                    accountRepository.saveAndFlush(user);
                    accountRepository.saveAndFlush(revenue);
                    holdRepository.saveAndFlush(hold);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = txRepository.saveAndFlush(new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.CAPTURE, captureAmt, holdNo));

                    // Double-entry: DEBIT USER FROZEN (-X), CREDIT PLATFORM_REVENUE (+Y),
                    // and if (X - Y > 0) CREDIT USER AVAILABLE +(X - Y)
                    if (surplusRefund > 0) {
                        entryRepository.saveAll(List.of(
                                new LedgerEntry(tx.getId(), user.getId(), BucketType.FROZEN,
                                        EntryDirection.DEBIT, original, user.getFrozenBalance()),
                                new LedgerEntry(tx.getId(), revenue.getId(), BucketType.AVAILABLE,
                                        EntryDirection.CREDIT, captureAmt, revenue.getAvailableBalance()),
                                new LedgerEntry(tx.getId(), user.getId(), BucketType.AVAILABLE,
                                        EntryDirection.CREDIT, surplusRefund, user.getAvailableBalance())));
                    } else {
                        entryRepository.saveAll(List.of(
                                new LedgerEntry(tx.getId(), user.getId(), BucketType.FROZEN,
                                        EntryDirection.DEBIT, original, user.getFrozenBalance()),
                                new LedgerEntry(tx.getId(), revenue.getId(), BucketType.AVAILABLE,
                                        EntryDirection.CREDIT, captureAmt, revenue.getAvailableBalance())));
                    }

                    HoldResponse resp = new HoldResponse(
                            hold.getHoldNo(),
                            txNo,
                            user.getId(),
                            original,
                            captureAmt,
                            surplusRefund,
                            HoldStatus.CAPTURED.name(),
                            user.getAvailableBalance(),
                            user.getFrozenBalance(),
                            hold.getExpiresAt(),
                            false);
                    tx.setResponseSnapshot(toJson(resp));
                    txRepository.saveAndFlush(tx);

                    long userId = user.getId();
                    registerAfterCommit(() -> {
                        if (surplusRefund > 0) {
                            redisCache.applyDeltaIfCached(userId, surplusRefund);
                        }
                        metrics.recordTx(TxType.CAPTURE.name());
                    });
                    return resp;
                });
    }

    public HoldResponse releaseHold(String holdNo, String idempotencyKey) {
        return releaseHoldInternal(holdNo, idempotencyKey, HoldStatus.RELEASED);
    }

    private HoldResponse releaseHoldInternal(String holdNo, String idempotencyKey, HoldStatus targetStatus) {
        String idem = normalizeIdempotencyKey(idempotencyKey);
        HoldRecord lookup = holdRepository.findByHoldNo(holdNo)
                .orElseThrow(() -> new ResourceNotFoundException("Hold not found: " + holdNo));

        return executeWithCasAndIdempotency(
                lookup.getAccountId(),
                idem,
                HoldResponse.class,
                () -> {
                    // Lock the hold row first (current read) so the ACTIVE check and the
                    // subsequent account read observe the same committed state.
                    HoldRecord hold = holdRepository.findByHoldNoForUpdate(holdNo)
                            .orElseThrow(() -> new ResourceNotFoundException("Hold not found: " + holdNo));
                    if (hold.getStatus() != HoldStatus.ACTIVE) {
                        throw new InvalidStateTransitionException(
                                "Hold " + holdNo + " cannot be released from status " + hold.getStatus());
                    }
                    long original = hold.getOriginalAmount();
                    Account user = loadActiveAccount(hold.getAccountId());

                    user.setFrozenBalance(user.getFrozenBalance() - original);
                    user.setAvailableBalance(user.getAvailableBalance() + original);
                    hold.setReleasedAmount(original);
                    hold.setStatus(targetStatus);

                    accountRepository.saveAndFlush(user);
                    holdRepository.saveAndFlush(hold);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = txRepository.saveAndFlush(new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.RELEASE, original, holdNo));

                    // Double-entry: DEBIT USER FROZEN (-X), CREDIT USER AVAILABLE (+X)
                    entryRepository.saveAll(List.of(
                            new LedgerEntry(tx.getId(), user.getId(), BucketType.FROZEN,
                                    EntryDirection.DEBIT, original, user.getFrozenBalance()),
                            new LedgerEntry(tx.getId(), user.getId(), BucketType.AVAILABLE,
                                    EntryDirection.CREDIT, original, user.getAvailableBalance())));

                    HoldResponse resp = new HoldResponse(
                            hold.getHoldNo(),
                            txNo,
                            user.getId(),
                            original,
                            0L,
                            original,
                            targetStatus.name(),
                            user.getAvailableBalance(),
                            user.getFrozenBalance(),
                            hold.getExpiresAt(),
                            false);
                    tx.setResponseSnapshot(toJson(resp));
                    txRepository.saveAndFlush(tx);

                    long userId = user.getId();
                    registerAfterCommit(() -> {
                        redisCache.applyDeltaIfCached(userId, original);
                        metrics.recordTx(TxType.RELEASE.name());
                    });
                    return resp;
                });
    }

    public TransactionResponse refund(String idempotencyKey, RefundRequest req) {
        validatePositiveAmount(req.refundAmount());
        String idem = normalizeIdempotencyKey(idempotencyKey);

        LedgerTransaction originalLookup = txRepository.findByTxNo(req.originalTxNo().trim())
                .orElseThrow(() -> new ResourceNotFoundException("Original transaction not found: " + req.originalTxNo()));

        return executeWithCasAndIdempotency(
                originalLookup.getAccountId(),
                idem,
                TransactionResponse.class,
                () -> {
                    LedgerTransaction orig = txRepository.findByTxNoForUpdate(req.originalTxNo().trim())
                            .orElseThrow(() -> new ResourceNotFoundException(
                                    "Original transaction not found: " + req.originalTxNo()));
                    if (orig.getTxType() != TxType.CAPTURE && orig.getTxType() != TxType.MICRO_CHARGE) {
                        throw new InvalidStateTransitionException(
                                "Only CAPTURE or MICRO_CHARGE transactions can be refunded; got " + orig.getTxType());
                    }
                    long refundable = orig.getAmount() - orig.getRefundedAmount();
                    if (req.refundAmount() > refundable) {
                        throw new InvalidStateTransitionException(
                                "Refund amount " + req.refundAmount() + " exceeds refundable remainder " + refundable);
                    }

                    Account user = loadActiveAccount(orig.getAccountId());
                    Account revenue = loadSystemAccount(revenueAccountNoFor(user.getId()));
                    if (revenue.getAvailableBalance() < req.refundAmount()) {
                        throw new InsufficientFundsException("Platform revenue balance insufficient for refund");
                    }

                    revenue.setAvailableBalance(revenue.getAvailableBalance() - req.refundAmount());
                    user.setAvailableBalance(user.getAvailableBalance() + req.refundAmount());
                    orig.setRefundedAmount(orig.getRefundedAmount() + req.refundAmount());
                    if (orig.getRefundedAmount() >= orig.getAmount()) {
                        orig.setStatus("REVERSED");
                    }

                    accountRepository.saveAndFlush(revenue);
                    accountRepository.saveAndFlush(user);
                    txRepository.saveAndFlush(orig);

                    String txNo = generateNo("TX");
                    LedgerTransaction refundTx = txRepository.saveAndFlush(new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.REFUND, req.refundAmount(), orig.getTxNo()));

                    // Double-entry append-only reversal: DEBIT PLATFORM_REVENUE (-Z), CREDIT USER_WALLET (+Z)
                    entryRepository.saveAll(List.of(
                            new LedgerEntry(refundTx.getId(), revenue.getId(), BucketType.AVAILABLE,
                                    EntryDirection.DEBIT, req.refundAmount(), revenue.getAvailableBalance()),
                            new LedgerEntry(refundTx.getId(), user.getId(), BucketType.AVAILABLE,
                                    EntryDirection.CREDIT, req.refundAmount(), user.getAvailableBalance())));

                    TransactionResponse resp = new TransactionResponse(
                            txNo,
                            user.getId(),
                            idem,
                            TxType.REFUND.name(),
                            req.refundAmount(),
                            user.getAvailableBalance(),
                            user.getFrozenBalance(),
                            "POSTED",
                            orig.getTxNo(),
                            false,
                            refundTx.getCreatedAt());
                    refundTx.setResponseSnapshot(toJson(resp));
                    txRepository.saveAndFlush(refundTx);

                    long userId = user.getId();
                    registerAfterCommit(() -> {
                        redisCache.applyDeltaIfCached(userId, req.refundAmount());
                        metrics.recordTx(TxType.REFUND.name());
                    });
                    return resp;
                });
    }

    /**
     * Background sweeper that automatically releases overdue ACTIVE pre-authorization holds.
     */
    @Scheduled(cron = "${ledgerflow.hold-expire-cron:0 */1 * * * *}")
    public int expireOverdueHolds() {
        List<HoldRecord> overdue = holdRepository.findExpiredHolds(
                HoldStatus.ACTIVE, Instant.now(), PageRequest.of(0, 100));
        int expiredCount = 0;
        for (HoldRecord hold : overdue) {
            try {
                releaseHoldInternal(
                        hold.getHoldNo(),
                        "auto-expire:" + hold.getHoldNo(),
                        HoldStatus.EXPIRED);
                expiredCount++;
            } catch (InvalidStateTransitionException ignored) {
                // Already captured or released concurrently by business thread
            } catch (Exception ex) {
                log.warn("Failed to auto-expire hold {}: {}", hold.getHoldNo(), ex.getMessage());
            }
        }
        return expiredCount;
    }

    private <T> T executeWithCasAndIdempotency(
            Long accountId,
            String idempotencyKey,
            Class<T> responseType,
            Supplier<T> transactionalWork) {
        int maxAttempts = Math.max(10, props.getOptimisticLockMaxRetries());
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            Optional<LedgerTransaction> existing =
                    txRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
            if (existing.isPresent() && existing.get().getResponseSnapshot() != null) {
                metrics.recordIdempotentHit();
                return markAsReplay(fromJson(existing.get().getResponseSnapshot(), responseType));
            }
            try {
                return requiresNewTx.execute(status -> {
                    Optional<LedgerTransaction> insideCheck =
                            txRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
                    if (insideCheck.isPresent() && insideCheck.get().getResponseSnapshot() != null) {
                        metrics.recordIdempotentHit();
                        return markAsReplay(fromJson(insideCheck.get().getResponseSnapshot(), responseType));
                    }
                    return transactionalWork.get();
                });
            } catch (DataIntegrityViolationException dupEx) {
                // Concurrent thread with identical (account_id, idempotency_key) committed first
                Optional<LedgerTransaction> committed =
                        txRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
                if (committed.isPresent() && committed.get().getResponseSnapshot() != null) {
                    metrics.recordIdempotentHit();
                    return markAsReplay(fromJson(committed.get().getResponseSnapshot(), responseType));
                }
                if (attempt == maxAttempts) {
                    throw dupEx;
                }
                sleepBackoff(attempt);
            } catch (OptimisticLockingFailureException | CannotAcquireLockException casEx) {
                if (attempt == maxAttempts) {
                    throw new LedgerException(
                            HttpStatus.CONFLICT,
                            "CONCURRENCY_CONFLICT",
                            "Exhausted CAS retries under extreme contention; safe to retry with same Idempotency-Key");
                }
                sleepBackoff(attempt);
            }
        }
        throw new IllegalStateException("Unreachable CAS loop exit");
    }

    @SuppressWarnings("unchecked")
    private <T> T markAsReplay(T obj) {
        if (obj instanceof TransactionResponse tr) {
            return (T) new TransactionResponse(
                    tr.txNo(), tr.accountId(), tr.idempotencyKey(), tr.txType(), tr.amount(),
                    tr.availableBalanceAfter(), tr.frozenBalanceAfter(), tr.status(),
                    tr.referenceId(), true, tr.timestamp());
        }
        if (obj instanceof HoldResponse hr) {
            return (T) new HoldResponse(
                    hr.holdNo(), hr.txNo(), hr.accountId(), hr.originalAmount(),
                    hr.capturedAmount(), hr.releasedAmount(), hr.status(),
                    hr.availableBalanceAfter(), hr.frozenBalanceAfter(), hr.expiresAt(), true);
        }
        return obj;
    }

    private Account loadActiveAccount(Long accountId) {
        Account account = accountRepository.findById(accountId)
                .orElseThrow(() -> new ResourceNotFoundException("Account not found: " + accountId));
        if (!"ACTIVE".equalsIgnoreCase(account.getStatus())) {
            throw new InvalidStateTransitionException("Account " + accountId + " is not ACTIVE");
        }
        return account;
    }

    private Account loadSystemAccount(String accountNo) {
        return accountRepository.findByAccountNo(accountNo)
                .orElseThrow(() -> new IllegalStateException("Missing system account: " + accountNo));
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

    private static void sleepBackoff(int attempt) {
        long sleepMs = Math.min(8L, 1L + ThreadLocalRandom.current().nextLong(Math.min(6, attempt + 1)));
        try {
            Thread.sleep(sleepMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    public static void validatePositiveAmount(long amount) {
        if (amount <= 0L) {
            throw new IllegalArgumentException("Amount must be strictly greater than 0 minor units");
        }
    }

    public static String normalizeIdempotencyKey(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Idempotency-Key header must not be blank");
        }
        String trimmed = key.trim();
        if (trimmed.length() > 128) {
            throw new IllegalArgumentException("Idempotency-Key exceeds max length of 128 characters");
        }
        return trimmed;
    }

    private static void validateNotBlank(String val, String field) {
        if (val == null || val.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    public static String generateNo(String prefix) {
        return prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 20).toUpperCase();
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize response snapshot", e);
        }
    }

    private <T> T fromJson(String json, Class<T> clazz) {
        try {
            return objectMapper.readValue(json, clazz);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize response snapshot", e);
        }
    }

    public static AccountResponse toAccountResponse(Account a) {
        return new AccountResponse(
                a.getId(),
                a.getAccountNo(),
                a.getTenantId(),
                a.getAccountType().name(),
                a.getCurrency(),
                a.getAvailableBalance(),
                a.getFrozenBalance(),
                a.getVersion(),
                a.getStatus());
    }
}
