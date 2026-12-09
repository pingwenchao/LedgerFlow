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

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> preDeductScript;
    private final DefaultRedisScript<List> rollbackScript;
    private final DefaultRedisScript<List> applyDeltaScript;
    private final LedgerProperties props;

    public record PreDeductResult(long code, long remainingBalance, String txNo) {
    }

    @SuppressWarnings("rawtypes")
    public RedisBalanceCacheService(
            StringRedisTemplate redisTemplate,
            @Qualifier("preDeductRedisScript") DefaultRedisScript<List> preDeductScript,
            @Qualifier("rollbackDeductRedisScript") DefaultRedisScript<List> rollbackScript,
            @Qualifier("applyDeltaIfCachedRedisScript") DefaultRedisScript<List> applyDeltaScript,
            LedgerProperties props) {
        this.redisTemplate = redisTemplate;
        this.preDeductScript = preDeductScript;
        this.rollbackScript = rollbackScript;
        this.applyDeltaScript = applyDeltaScript;
        this.props = props;
    }

    public static String balanceKey(Long accountId) {
        return "ledger:bal:" + accountId;
    }

    public static String idempotencyKey(Long accountId, String idemKey) {
        return "ledger:idem:" + accountId + ":" + idemKey;
    }

    public void initAccountBalance(Long accountId, long initialBalance) {
        redisTemplate.opsForValue().setIfAbsent(
                balanceKey(accountId),
                Long.toString(initialBalance),
                Duration.ofDays(7));
    }

    public void warmBalanceIfAbsent(Long accountId, long dbAvailableBalance) {
        redisTemplate.opsForValue().setIfAbsent(
                balanceKey(accountId),
                Long.toString(dbAvailableBalance),
                Duration.ofDays(7));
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
     * Authoritatively repair a drifted Redis balance key from the reconciled MySQL ledger truth.
     */
    public void forceSyncBalance(Long accountId, long dbAvailableBalance) {
        redisTemplate.opsForValue().set(
                balanceKey(accountId),
                Long.toString(dbAvailableBalance),
                Duration.ofDays(7));
    }

    /**
     * Authoritatively align Redis balance to the reconciled ledger truth if the account is cached.
     */
    public void syncBalanceIfCached(Long accountId, long dbAvailableBalance) {
        String key = balanceKey(accountId);
        if (Boolean.TRUE.equals(redisTemplate.hasKey(key))) {
            redisTemplate.opsForValue().set(key, Long.toString(dbAvailableBalance), Duration.ofDays(7));
        }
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

    public PreDeductResult preDeduct(Long accountId, String idemKey, long amount, String candidateTxNo) {
        List<?> raw = redisTemplate.execute(
                preDeductScript,
                List.of(balanceKey(accountId), idempotencyKey(accountId, idemKey)),
                Long.toString(amount),
                Long.toString(props.getIdempotencyTtlSeconds()),
                candidateTxNo);
        if (raw == null || raw.size() < 3) {
            throw new IllegalStateException("Unexpected null response from pre_deduct.lua");
        }
        long code = ((Number) raw.get(0)).longValue();
        long remaining = ((Number) raw.get(1)).longValue();
        String txNo = String.valueOf(raw.get(2));
        return new PreDeductResult(code, remaining, txNo);
    }

    public void rollbackPreDeduct(Long accountId, String idemKey, long amount, String txNo) {
        redisTemplate.execute(
                rollbackScript,
                List.of(balanceKey(accountId), idempotencyKey(accountId, idemKey)),
                Long.toString(amount),
                txNo);
    }
}
