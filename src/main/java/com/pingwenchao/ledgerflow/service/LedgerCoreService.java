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
import com.pingwenchao.ledgerflow.dto.ApiDtos;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.RefundRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.exception.IdempotencyConflictException;
import com.pingwenchao.ledgerflow.exception.InsufficientFundsException;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.LedgerException;
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.HoldRecordRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.service.RedisBalanceCacheService.ReserveResult;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataIntegrityViolationException;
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

    public record AccountCreationResult(AccountResponse account, boolean created) {
    }

    public AccountResponse createAccount(CreateAccountRequest req) {
        return createAccount(null, req).account();
    }

    public AccountCreationResult createAccount(String idempotencyKey, CreateAccountRequest req) {
        validateNotBlank(req.accountNo(), "accountNo");
        validateNotBlank(req.tenantId(), "tenantId");
        String trimmedAccountNo = req.accountNo().trim();
        String trimmedTenantId = req.tenantId().trim();
        if (trimmedAccountNo.length() > 64) {
            throw new IllegalArgumentException("accountNo must not exceed 64 characters");
        }
        if (trimmedTenantId.length() > 64) {
            throw new IllegalArgumentException("tenantId must not exceed 64 characters");
        }
        String normalizedCurrency = (req.currency() == null || req.currency().isBlank())
                ? "CNY"
                : req.currency().trim().toUpperCase(Locale.ROOT);
        if (!"CNY".equals(normalizedCurrency)) {
            throw new IllegalArgumentException(
                    "Unsupported currency '" + req.currency() + "'; LedgerFlow currently supports only CNY");
        }
        String idem = idempotencyKey != null ? normalizeIdempotencyKey(idempotencyKey) : null;
        String requestHash = computeRequestHash(
                "CREATE_ACCOUNT", 0L, 0L, trimmedTenantId + "|" + trimmedAccountNo + "|" + normalizedCurrency);

        record AccountSaveOutcome(Account account, boolean created) {
        }

        AccountSaveOutcome outcome;
        try {
            outcome = requiresNewTx.execute(status -> {
                if (idem != null) {
                    Optional<Account> byIdem = accountRepository.findByIdempotencyKey(idem);
                    if (byIdem.isPresent()) {
                        Account existing = byIdem.get();
                        verifyAccountIdempotencyHash(existing, idem, requestHash);
                        metrics.recordIdempotentHit();
                        return new AccountSaveOutcome(existing, false);
                    }
                }
                Optional<Account> existingByNo = accountRepository.findByAccountNo(trimmedAccountNo);
                if (existingByNo.isPresent()) {
                    verifySameTenant(existingByNo.get(), trimmedTenantId);
                    return new AccountSaveOutcome(existingByNo.get(), false);
                }
                Account account = new Account(
                        trimmedAccountNo,
                        trimmedTenantId,
                        AccountType.USER_WALLET,
                        normalizedCurrency);
                account.setIdempotencyKey(idem);
                account.setRequestHash(requestHash);
                return new AccountSaveOutcome(accountRepository.saveAndFlush(account), true);
            });
        } catch (DataIntegrityViolationException dupEx) {
            if (idem != null) {
                Optional<Account> byIdem = accountRepository.findByIdempotencyKey(idem);
                if (byIdem.isPresent()) {
                    verifyAccountIdempotencyHash(byIdem.get(), idem, requestHash);
                    metrics.recordIdempotentHit();
                    outcome = new AccountSaveOutcome(byIdem.get(), false);
                } else {
                    Account existing = accountRepository.findByAccountNo(trimmedAccountNo)
                            .orElseThrow(() -> dupEx);
                    verifySameTenant(existing, trimmedTenantId);
                    outcome = new AccountSaveOutcome(existing, false);
                }
            } else {
                Account existing = accountRepository.findByAccountNo(trimmedAccountNo)
                        .orElseThrow(() -> dupEx);
                verifySameTenant(existing, trimmedTenantId);
                outcome = new AccountSaveOutcome(existing, false);
            }
        }

        Account saved = outcome.account();
        try {
            redisCache.initAccountBalance(saved.getId(), saved.getAvailableBalance());
        } catch (Exception ex) {
            log.warn("Post-commit Redis initAccountBalance failed for account {}: {}",
                    saved.getId(), ex.getMessage());
            metrics.recordRedisSyncError();
        }
        return new AccountCreationResult(toAccountResponse(saved), outcome.created());
    }

    private static void verifyAccountIdempotencyHash(Account existing, String idem, String requestHash) {
        if (existing.getRequestHash() != null && !existing.getRequestHash().equals(requestHash)) {
            throw new IdempotencyConflictException(
                    "Idempotency-Key '" + idem + "' was already used with a different account creation payload");
        }
    }

    private static void verifySameTenant(Account existing, String requestedTenantId) {
        if (!existing.getTenantId().equals(requestedTenantId)) {
            throw new LedgerException(
                    HttpStatus.CONFLICT,
                    "ACCOUNT_NO_CONFLICT",
                    "Account number '" + existing.getAccountNo() + "' already belongs to another tenant");
        }
    }

    public AccountResponse getAccount(Long accountId) {
        Account account = accountRepository.findById(accountId)
                .orElseThrow(() -> new ResourceNotFoundException("Account not found: " + accountId));
        return toAccountResponse(account);
    }

    public TransactionResponse deposit(String idempotencyKey, DepositRequest req) {
        validatePositiveAmount(req.amount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        String requestHash = computeRequestHash("DEPOSIT", req.accountId(), req.amount(), req.referenceId());

        return executeWithCasAndIdempotency(
                req.accountId(),
                idem,
                TxType.DEPOSIT,
                requestHash,
                TransactionResponse.class,
                () -> {
                    Account user = loadActiveAccount(req.accountId());
                    Account clearing = loadSystemAccountForUpdate(clearingAccountNoFor(user.getId()));

                    clearing.setAvailableBalance(Math.subtractExact(clearing.getAvailableBalance(), req.amount()));
                    user.setAvailableBalance(Math.addExact(user.getAvailableBalance(), req.amount()));
                    saveAccountsInIdOrder(clearing, user);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.DEPOSIT, req.amount(), req.referenceId());
                    tx.setRequestHash(requestHash);
                    tx = txRepository.saveAndFlush(tx);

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
                        safeApplyDeltaIfCached(userId, req.amount());
                        metrics.recordTx(TxType.DEPOSIT.name());
                    });
                    return resp;
                });
    }

    public TransactionResponse directCharge(String idempotencyKey, DirectChargeRequest req) {
        validatePositiveAmount(req.amount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        String requestHash = computeRequestHash("DIRECT_CHARGE", req.accountId(), req.amount(), req.referenceId());

        return executeWithCasAndIdempotency(
                req.accountId(),
                idem,
                TxType.CAPTURE,
                requestHash,
                TransactionResponse.class,
                () -> {
                    Account user = loadActiveAccount(req.accountId());
                    if (user.getAvailableBalance() < req.amount()) {
                        metrics.recordInsufficientFunds();
                        throw new InsufficientFundsException(
                                "Insufficient available balance: " + user.getAvailableBalance() + " < " + req.amount());
                    }
                    Account revenue = loadSystemAccountForUpdate(revenueAccountNoFor(user.getId()));

                    revenue.setAvailableBalance(Math.addExact(revenue.getAvailableBalance(), req.amount()));
                    user.setAvailableBalance(Math.subtractExact(user.getAvailableBalance(), req.amount()));
                    saveAccountsInIdOrder(revenue, user);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.CAPTURE, req.amount(), req.referenceId());
                    tx.setRequestHash(requestHash);
                    tx = txRepository.saveAndFlush(tx);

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
                    entryRepository.flush();

                    // Atomic cross-path reservation AFTER all MySQL constraints/CAS/idempotency locks succeed
                    // and BEFORE COMMIT: blocks double-spend against in-flight Path B Kafka deductions!
                    long userId = user.getId();
                    reserveRedisAndRegisterSync(userId, req.amount(), TxType.CAPTURE.name());
                    return resp;
                });
    }

    public HoldResponse createHold(String idempotencyKey, CreateHoldRequest req) {
        validatePositiveAmount(req.amount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        long ttl;
        if (req.ttlSeconds() == null) {
            ttl = props.getHoldDefaultTtlSeconds();
        } else if (req.ttlSeconds() < 1L || req.ttlSeconds() > ApiDtos.MAX_HOLD_TTL_SECONDS) {
            throw new IllegalArgumentException(
                    "ttlSeconds must be between 1 and " + ApiDtos.MAX_HOLD_TTL_SECONDS + " seconds");
        } else {
            ttl = req.ttlSeconds();
        }
        String holdTargetRef = (req.referenceId() == null ? "" : req.referenceId().trim()) + "|ttl=" + ttl;
        String requestHash = computeRequestHash("HOLD", req.accountId(), req.amount(), holdTargetRef);

        return executeWithCasAndIdempotency(
                req.accountId(),
                idem,
                TxType.HOLD,
                requestHash,
                HoldResponse.class,
                () -> {
                    Account user = loadActiveAccount(req.accountId());
                    if (user.getAvailableBalance() < req.amount()) {
                        metrics.recordInsufficientFunds();
                        throw new InsufficientFundsException(
                                "Insufficient available balance for hold: " + user.getAvailableBalance());
                    }

                    user.setAvailableBalance(Math.subtractExact(user.getAvailableBalance(), req.amount()));
                    user.setFrozenBalance(Math.addExact(user.getFrozenBalance(), req.amount()));
                    accountRepository.saveAndFlush(user);

                    String holdNo = generateNo("HLD");
                    Instant expiresAt = Instant.now().plusSeconds(ttl);
                    HoldRecord hold = holdRepository.saveAndFlush(
                            new HoldRecord(holdNo, user.getId(), req.amount(), expiresAt));

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.HOLD, req.amount(), holdNo);
                    tx.setRequestHash(requestHash);
                    tx = txRepository.saveAndFlush(tx);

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
                    entryRepository.flush();

                    long userId = user.getId();
                    reserveRedisAndRegisterSync(userId, req.amount(), TxType.HOLD.name());
                    return resp;
                });
    }

    public HoldResponse captureHold(String holdNo, String idempotencyKey, CaptureHoldRequest req) {
        validatePositiveAmount(req.captureAmount());
        String idem = normalizeIdempotencyKey(idempotencyKey);

        HoldRecord lookup = holdRepository.findByHoldNo(holdNo)
                .orElseThrow(() -> new ResourceNotFoundException("Hold not found: " + holdNo));
        String requestHash = computeRequestHash("CAPTURE_HOLD", lookup.getAccountId(), req.captureAmount(), holdNo);

        return executeWithCasAndIdempotency(
                lookup.getAccountId(),
                idem,
                TxType.CAPTURE,
                requestHash,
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
                    if (!hold.getExpiresAt().isAfter(Instant.now())) {
                        throw new InvalidStateTransitionException(
                                "Hold " + holdNo + " expired at " + hold.getExpiresAt() + " and cannot be captured");
                    }
                    long original = hold.getOriginalAmount();
                    long captureAmt = req.captureAmount();
                    if (captureAmt > original) {
                        throw new LedgerException(
                                HttpStatus.BAD_REQUEST,
                                "CAPTURE_EXCEEDS_HOLD",
                                "Capture amount " + captureAmt + " exceeds frozen hold amount " + original);
                    }
                    long surplusRefund = Math.subtractExact(original, captureAmt);

                    Account user = loadActiveAccount(hold.getAccountId());
                    if (user.getFrozenBalance() < original) {
                        throw new InvalidStateTransitionException("Corrupted frozen balance on account " + user.getId());
                    }
                    Account revenue = loadSystemAccountForUpdate(revenueAccountNoFor(user.getId()));

                    revenue.setAvailableBalance(Math.addExact(revenue.getAvailableBalance(), captureAmt));
                    user.setFrozenBalance(Math.subtractExact(user.getFrozenBalance(), original));
                    if (surplusRefund > 0) {
                        user.setAvailableBalance(Math.addExact(user.getAvailableBalance(), surplusRefund));
                    }

                    hold.setCapturedAmount(captureAmt);
                    hold.setReleasedAmount(surplusRefund);
                    hold.setStatus(HoldStatus.CAPTURED);

                    saveAccountsInIdOrder(revenue, user);
                    holdRepository.saveAndFlush(hold);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.CAPTURE, captureAmt, holdNo);
                    tx.setRequestHash(requestHash);
                    tx = txRepository.saveAndFlush(tx);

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
                            safeApplyDeltaIfCached(userId, surplusRefund);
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
        String requestHash = computeRequestHash("RELEASE_HOLD", lookup.getAccountId(), 0L, holdNo);

        return executeWithCasAndIdempotency(
                lookup.getAccountId(),
                idem,
                TxType.RELEASE,
                requestHash,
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
                    if (user.getFrozenBalance() < original) {
                        throw new InvalidStateTransitionException("Corrupted frozen balance on account " + user.getId());
                    }

                    user.setFrozenBalance(Math.subtractExact(user.getFrozenBalance(), original));
                    user.setAvailableBalance(Math.addExact(user.getAvailableBalance(), original));
                    hold.setReleasedAmount(original);
                    hold.setStatus(targetStatus);

                    accountRepository.saveAndFlush(user);
                    holdRepository.saveAndFlush(hold);

                    String txNo = generateNo("TX");
                    LedgerTransaction tx = new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.RELEASE, original, holdNo);
                    tx.setRequestHash(requestHash);
                    tx = txRepository.saveAndFlush(tx);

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
                        safeApplyDeltaIfCached(userId, original);
                        metrics.recordTx(TxType.RELEASE.name());
                    });
                    return resp;
                });
    }

    public TransactionResponse refund(String idempotencyKey, RefundRequest req) {
        validatePositiveAmount(req.refundAmount());
        String idem = normalizeIdempotencyKey(idempotencyKey);
        validateNotBlank(req.originalTxNo(), "originalTxNo");
        String trimmedOrigTxNo = req.originalTxNo().trim();

        LedgerTransaction originalLookup = txRepository.findByTxNo(trimmedOrigTxNo)
                .orElseThrow(() -> new ResourceNotFoundException("Original transaction not found: " + req.originalTxNo()));
        String requestHash = computeRequestHash(
                "REFUND", originalLookup.getAccountId(), req.refundAmount(), trimmedOrigTxNo);

        return executeWithCasAndIdempotency(
                originalLookup.getAccountId(),
                idem,
                TxType.REFUND,
                requestHash,
                TransactionResponse.class,
                () -> {
                    LedgerTransaction orig = txRepository.findByTxNoForUpdate(trimmedOrigTxNo)
                            .orElseThrow(() -> new ResourceNotFoundException(
                                    "Original transaction not found: " + req.originalTxNo()));
                    if (orig.getTxType() != TxType.CAPTURE && orig.getTxType() != TxType.MICRO_CHARGE) {
                        throw new InvalidStateTransitionException(
                                "Only CAPTURE or MICRO_CHARGE transactions can be refunded; got " + orig.getTxType());
                    }
                    long refundable = Math.subtractExact(orig.getAmount(), orig.getRefundedAmount());
                    if (req.refundAmount() > refundable) {
                        throw new InvalidStateTransitionException(
                                "Refund amount " + req.refundAmount() + " exceeds refundable remainder " + refundable);
                    }

                    Account user = loadActiveAccount(orig.getAccountId());
                    Account revenue = loadSystemAccountForUpdate(revenueAccountNoFor(user.getId()));
                    if (revenue.getAvailableBalance() < req.refundAmount()) {
                        throw new InsufficientFundsException("Platform revenue balance insufficient for refund");
                    }

                    revenue.setAvailableBalance(Math.subtractExact(revenue.getAvailableBalance(), req.refundAmount()));
                    user.setAvailableBalance(Math.addExact(user.getAvailableBalance(), req.refundAmount()));
                    orig.setRefundedAmount(Math.addExact(orig.getRefundedAmount(), req.refundAmount()));
                    if (orig.getRefundedAmount() >= orig.getAmount()) {
                        orig.setStatus("REVERSED");
                    }

                    saveAccountsInIdOrder(revenue, user);
                    txRepository.saveAndFlush(orig);

                    String txNo = generateNo("TX");
                    LedgerTransaction refundTx = new LedgerTransaction(
                            txNo, user.getId(), idem, TxType.REFUND, req.refundAmount(), orig.getTxNo());
                    refundTx.setRequestHash(requestHash);
                    refundTx = txRepository.saveAndFlush(refundTx);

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
                        safeApplyDeltaIfCached(userId, req.refundAmount());
                        metrics.recordTx(TxType.REFUND.name());
                    });
                    return resp;
                });
    }

    /**
     * Background sweeper that drains all overdue ACTIVE pre-authorization holds using
     * cursor pagination (id > afterId) so any single stuck hold can never starve remaining holds.
     */
    @Scheduled(cron = "${ledgerflow.hold-expire-cron:0 */1 * * * *}")
    public int expireOverdueHolds() {
        int expiredCount = 0;
        long afterId = 0L;
        Instant cutoff = Instant.now();

        while (true) {
            List<HoldRecord> overdue = holdRepository.findExpiredHoldsAfterId(
                    HoldStatus.ACTIVE, cutoff, afterId, PageRequest.of(0, 100));
            if (overdue.isEmpty()) {
                break;
            }
            for (HoldRecord hold : overdue) {
                afterId = hold.getId();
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
        }
        return expiredCount;
    }

    private void reserveRedisAndRegisterSync(Long userId, long amount, String txTypeName) {
        ReserveResult res = redisCache.reserveIfCached(userId, amount);
        if (res.code() == RedisBalanceCacheService.RESERVE_INSUFFICIENT) {
            metrics.recordInsufficientFunds();
            throw new InsufficientFundsException(
                    "Insufficient cached available balance (in-flight micro-billing reservation): "
                            + res.balance() + " < " + amount);
        }
        boolean reserved = (res.code() == RedisBalanceCacheService.RESERVE_RESERVED);
        try {
            if (TransactionSynchronizationManager.isSynchronizationActive()) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        metrics.recordTx(txTypeName);
                    }

                    @Override
                    public void afterCompletion(int status) {
                        if (reserved && status == STATUS_ROLLED_BACK) {
                            safeApplyDeltaIfCached(userId, amount);
                        }
                    }
                });
            } else {
                metrics.recordTx(txTypeName);
            }
        } catch (RuntimeException ex) {
            if (reserved) {
                safeApplyDeltaIfCached(userId, amount);
            }
            throw ex;
        }
    }

    private void safeApplyDeltaIfCached(Long accountId, long delta) {
        try {
            redisCache.applyDeltaIfCached(accountId, delta);
        } catch (Exception ex) {
            log.warn("Post-commit Redis applyDeltaIfCached({}, {}) failed (reconciliation will heal): {}",
                    accountId, delta, ex.getMessage());
            metrics.recordRedisSyncError();
        }
    }

    private <T> T executeWithCasAndIdempotency(
            Long accountId,
            String idempotencyKey,
            TxType expectedTxType,
            String requestHash,
            Class<T> responseType,
            Supplier<T> transactionalWork) {
        int maxAttempts = Math.max(10, props.getOptimisticLockMaxRetries());
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            Optional<LedgerTransaction> existing =
                    txRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
            if (existing.isPresent()) {
                T replay = validateAndBuildReplay(existing.get(), expectedTxType, requestHash, responseType);
                if (replay != null) {
                    return replay;
                }
            }
            try {
                return requiresNewTx.execute(status -> {
                    Optional<LedgerTransaction> insideCheck =
                            txRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
                    if (insideCheck.isPresent()) {
                        T replay = validateAndBuildReplay(insideCheck.get(), expectedTxType, requestHash, responseType);
                        if (replay != null) {
                            return replay;
                        }
                    }
                    return transactionalWork.get();
                });
            } catch (DataIntegrityViolationException dupEx) {
                // Only treat as idempotency race if (account_id, idempotency_key) was actually committed;
                // otherwise rethrow immediately (avoids 60x retry storm on length/check constraint errors!)
                Optional<LedgerTransaction> committed =
                        txRepository.findByAccountIdAndIdempotencyKey(accountId, idempotencyKey);
                if (committed.isPresent()) {
                    T replay = validateAndBuildReplay(committed.get(), expectedTxType, requestHash, responseType);
                    if (replay != null) {
                        return replay;
                    }
                }
                throw dupEx;
            } catch (ConcurrencyFailureException casEx) {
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

    private <T> T validateAndBuildReplay(
            LedgerTransaction existing,
            TxType expectedTxType,
            String requestHash,
            Class<T> responseType) {
        if (existing.getTxType() != expectedTxType) {
            throw new IdempotencyConflictException(
                    "Idempotency-Key '" + existing.getIdempotencyKey()
                            + "' was already used for " + existing.getTxType()
                            + " and cannot be reused for " + expectedTxType);
        }
        if (existing.getRequestHash() != null && !existing.getRequestHash().equals(requestHash)) {
            throw new IdempotencyConflictException(
                    "Idempotency-Key '" + existing.getIdempotencyKey()
                            + "' was already used with a different request payload");
        }
        if (existing.getResponseSnapshot() == null) {
            return null;
        }
        metrics.recordIdempotentHit();
        return markAsReplay(fromJson(existing.getResponseSnapshot(), responseType));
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
        if (account.getAccountType() != AccountType.USER_WALLET) {
            throw new InvalidStateTransitionException(
                    "System account " + accountId + " (" + account.getAccountType()
                            + ") cannot be accessed via public billing API");
        }
        if (!"ACTIVE".equalsIgnoreCase(account.getStatus())) {
            throw new InvalidStateTransitionException("Account " + accountId + " is not ACTIVE");
        }
        return account;
    }

    /**
     * Pessimistically lock the 1/16 sharded system counterparty account in InnoDB so
     * concurrent transactions sharing the same shard serialize cleanly without triggering
     * 60x @Version CAS rollback storms, while preserving exact LedgerEntry.balance_after auditability.
     */
    private Account loadSystemAccountForUpdate(String accountNo) {
        return accountRepository.findByAccountNoForUpdate(accountNo)
                .orElseThrow(() -> new IllegalStateException("Missing system account: " + accountNo));
    }

    /**
     * Flush two accounts dynamically in strict account_id ASC order to eliminate InnoDB AB-BA deadlocks
     * regardless of ID assignment order.
     */
    private void saveAccountsInIdOrder(Account first, Account second) {
        if (first.getId() <= second.getId()) {
            accountRepository.saveAndFlush(first);
            accountRepository.saveAndFlush(second);
        } else {
            accountRepository.saveAndFlush(second);
            accountRepository.saveAndFlush(first);
        }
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
        if (amount > ApiDtos.MAX_SAFE_AMOUNT) {
            throw new IllegalArgumentException("Amount exceeds maximum safe minor-unit limit");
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

    public static String computeRequestHash(String operation, Long accountId, long amount, String targetRef) {
        String canonical = operation + "|" + accountId + "|" + amount + "|"
                + (targetRef == null ? "" : targetRef.trim());
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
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
