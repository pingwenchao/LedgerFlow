-- Atomic compensation rollback if Kafka publish fails right after pre_deduct.lua
-- KEYS[1]: balance key, e.g. ledger:bal:{accountId}
-- KEYS[2]: idempotency key, e.g. ledger:idem:{accountId}:{idemKey}
-- ARGV[1]: charge amount to refund (integer > 0)
-- ARGV[2]: expected idempotency payload "txNo|amount|requestHash" (only rollback if we own this key!)

local existingPayload = redis.call('GET', KEYS[2])
if existingPayload == ARGV[2] or existingPayload == ('UNCERTAIN|' .. ARGV[2]) then
    redis.call('DEL', KEYS[2])
    if redis.call('EXISTS', KEYS[1]) == 1 then
        local restored = redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))
        return {1, restored}
    end
    return {1, 0}
end
return {0, tonumber(redis.call('GET', KEYS[1]) or 0)}
