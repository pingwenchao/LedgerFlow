package com.pingwenchao.ledgerflow.service;

import com.pingwenchao.ledgerflow.config.LedgerProperties;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

@Service
public class RedisBalanceCacheService {

    public static final long CODE_SUCCESS = 1L;
    public static final long CODE_DUPLICATE = 0L;
    public static final long CODE_INSUFFICIENT = -1L;
    public static final long CODE_CACHE_MISS = -2L;

    public static final long RESERVE_RESERVED = 1L;
    public static final long RESERVE_NOT_CACHED = 0L;
    public static final long RESERVE_INSUFFICIENT = -1L;

    private static final Duration BALANCE_CACHE_TTL = Duration.ofDays(7);

    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> preDeductScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> rollbackScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> applyDeltaScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> reserveIfCachedScript;
    private final DefaultRedisScript<Long> casSyncBalanceScript;
    private final LedgerProperties props;

    public record PreDeductResult(
            long code,
            long remainingBalance,
            String txNo,
            long storedAmount,
            String storedHash) {
    }

    public record ReserveResult(long code, long balance) {
    }

    @SuppressWarnings("rawtypes")
    public RedisBalanceCacheService(
            StringRedisTemplate redisTemplate,
            @Qualifier("preDeductRedisScript") DefaultRedisScript<List> preDeductScript,
            @Qualifier("rollbackDeductRedisScript") DefaultRedisScript<List> rollbackScript,
            @Qualifier("applyDeltaIfCachedRedisScript") DefaultRedisScript<List> applyDeltaScript,
            @Qualifier("reserveIfCachedRedisScript") DefaultRedisScript<List> reserveIfCachedScript,
            @Qualifier("casSyncBalanceRedisScript") DefaultRedisScript<Long> casSyncBalanceScript,
            LedgerProperties props) {
        this.redisTemplate = redisTemplate;
        this.preDeductScript = preDeductScript;
        this.rollbackScript = rollbackScript;
        this.applyDeltaScript = applyDeltaScript;
        this.reserveIfCachedScript = reserveIfCachedScript;
        this.casSyncBalanceScript = casSyncBalanceScript;
        this.props = props;
    }

    public static String balanceKey(Long accountId) {
        return "ledger:bal:" + accountId;
    }

    public static String idempotencyKey(Long accountId, String idemKey) {
        return "ledger:idem:" + accountId + ":" + idemKey;
    }

    public static String encodeIdemPayload(String txNo, long amount, String requestHash) {
        return txNo + "|" + amount + "|" + (requestHash != null ? requestHash : "");
    }

    public void initAccountBalance(Long accountId, long initialBalance) {
        redisTemplate.opsForValue().setIfAbsent(
                balanceKey(accountId),
                Long.toString(initialBalance),
                BALANCE_CACHE_TTL);
    }

    public void warmBalanceIfAbsent(Long accountId, long dbAvailableBalance) {
        redisTemplate.opsForValue().setIfAbsent(
                balanceKey(accountId),
                Long.toString(dbAvailableBalance),
                BALANCE_CACHE_TTL);
    }

    public Optional<Long> getCachedBalance(Long accountId) {
        String raw = redisTemplate.opsForValue().get(balanceKey(accountId));
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(Long.parseLong(raw.trim()));
        } catch (NumberFormatException ex) {
            return Optional.empty();
        }
    }

    /**
     * Atomically repair a drifted Redis balance key ONLY if its current value still equals
     * the observed drifted value, preventing reconciliation from clobbering concurrent traffic.
     */
    public boolean casSyncBalance(Long accountId, long expectedDrifted, long authoritativeBalance) {
        Long swapped = redisTemplate.execute(
                casSyncBalanceScript,
                List.of(balanceKey(accountId)),
                Long.toString(expectedDrifted),
                Long.toString(authoritativeBalance),
                Long.toString(BALANCE_CACHE_TTL.toSeconds()));
        return Long.valueOf(1L).equals(swapped);
    }

    /**
     * Atomically align Redis balance to the reconciled ledger truth if the account key exists (SET ... XX).
     */
    public void syncBalanceIfCached(Long accountId, long dbAvailableBalance) {
        redisTemplate.opsForValue().setIfPresent(
                balanceKey(accountId),
                Long.toString(dbAvailableBalance),
                BALANCE_CACHE_TTL);
    }

    /**
     * Atomically apply an exact signed delta after MySQL commit ONLY if the account key
     * already exists in Redis. If the key has expired/evicted, leave it absent so the next
     * hot read warms accurately from MySQL without ever creating a phantom 0-based balance.
     */
    public void applyDeltaIfCached(Long accountId, long delta) {
        if (delta == 0L) {
            return;
        }
        redisTemplate.execute(
                applyDeltaScript,
                List.of(balanceKey(accountId)),
                Long.toString(delta));
    }

    /**
     * Atomically check and reserve balance from Redis if cached for Path A debits/holds,
     * mathematically preventing cross-path double-spend against in-flight Path B Kafka deductions.
     */
    public ReserveResult reserveIfCached(Long accountId, long amount) {
        List<?> raw = redisTemplate.execute(
                reserveIfCachedScript,
                List.of(balanceKey(accountId)),
                Long.toString(amount));
        if (raw == null || raw.size() < 2) {
            throw new IllegalStateException("Unexpected null response from reserve_if_cached.lua");
        }
        long code = ((Number) raw.get(0)).longValue();
        long balance = ((Number) raw.get(1)).longValue();
        return new ReserveResult(code, balance);
    }

    public PreDeductResult preDeduct(
            Long accountId,
            String idemKey,
            long amount,
            String candidateTxNo,
            String requestHash) {
        String encodedPayload = encodeIdemPayload(candidateTxNo, amount, requestHash);
        List<?> raw = redisTemplate.execute(
                preDeductScript,
                List.of(balanceKey(accountId), idempotencyKey(accountId, idemKey)),
                Long.toString(amount),
                Long.toString(props.getIdempotencyTtlSeconds()),
                encodedPayload);
        if (raw == null || raw.size() < 3) {
            throw new IllegalStateException("Unexpected null response from pre_deduct.lua");
        }
        long code = ((Number) raw.get(0)).longValue();
        long remaining = ((Number) raw.get(1)).longValue();
        String payload = raw.get(2) != null ? String.valueOf(raw.get(2)) : "";

        if (code == CODE_SUCCESS || code == CODE_DUPLICATE) {
            String[] parts = payload.split("\\|", 3);
            if (parts.length == 3) {
                long storedAmt = Long.parseLong(parts[1]);
                return new PreDeductResult(code, remaining, parts[0], storedAmt, parts[2]);
            }
            return new PreDeductResult(code, remaining, payload, amount, null);
        }
        return new PreDeductResult(code, remaining, "", 0L, null);
    }

    public void rollbackPreDeduct(
            Long accountId,
            String idemKey,
            long amount,
            String txNo,
            String requestHash) {
        String expectedPayload = encodeIdemPayload(txNo, amount, requestHash);
        redisTemplate.execute(
                rollbackScript,
                List.of(balanceKey(accountId), idempotencyKey(accountId, idemKey)),
                Long.toString(amount),
                expectedPayload);
    }
}
