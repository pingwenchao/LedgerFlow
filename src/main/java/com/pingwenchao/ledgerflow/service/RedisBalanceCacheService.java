package com.pingwenchao.ledgerflow.service;

import com.pingwenchao.ledgerflow.config.LedgerProperties;
import java.time.Duration;
import java.util.List;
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
    private final LedgerProperties props;

    public record PreDeductResult(long code, long remainingBalance, String txNo) {
    }

    @SuppressWarnings("rawtypes")
    public RedisBalanceCacheService(
            StringRedisTemplate redisTemplate,
            @Qualifier("preDeductRedisScript") DefaultRedisScript<List> preDeductScript,
            @Qualifier("rollbackDeductRedisScript") DefaultRedisScript<List> rollbackScript,
            LedgerProperties props) {
        this.redisTemplate = redisTemplate;
        this.preDeductScript = preDeductScript;
        this.rollbackScript = rollbackScript;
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

    /**
     * Apply an exact delta after MySQL commit if the account is cached in Redis,
     * preserving in-flight micro-charge pre-deductions without clobbering them.
     */
    public void applyDeltaIfCached(Long accountId, long delta) {
        if (delta == 0L) {
            return;
        }
        String key = balanceKey(accountId);
        Boolean exists = redisTemplate.hasKey(key);
        if (Boolean.TRUE.equals(exists)) {
            redisTemplate.opsForValue().increment(key, delta);
        }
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
