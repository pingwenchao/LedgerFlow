-- KEYS[1]: balance key, e.g. ledger:bal:{accountId}
-- KEYS[2]: idempotency key, e.g. ledger:idem:{accountId}:{idemKey}
-- ARGV[1]: charge amount (integer > 0)
-- ARGV[2]: idempotency TTL in seconds (e.g. 86400)
-- ARGV[3]: encoded idempotency payload "txNo|amount|requestHash"
-- ARGV[4]: sliding balance TTL in seconds (aligned <= idempotency TTL, e.g. 86400)
-- Return: {code, remaining_balance, existing_or_new_payload}
--   1  = SUCCESS (deducted)
--   0  = DUPLICATE (already processed, idempotent hit)
--  -1  = INSUFFICIENT_FUNDS
--  -2  = CACHE_MISS (account not warmed in Redis)

local existingPayload = redis.call('GET', KEYS[2])
if existingPayload then
    return {0, tonumber(redis.call('GET', KEYS[1]) or 0), existingPayload}
end

local bal = redis.call('GET', KEYS[1])
if not bal then
    return {-2, 0, ''}
end

local current = tonumber(bal)
local amount = tonumber(ARGV[1])
if current < amount then
    return {-1, current, ''}
end

local remaining = redis.call('DECRBY', KEYS[1], amount)
local balTtl = tonumber(ARGV[4] or ARGV[2])
redis.call('EXPIRE', KEYS[1], balTtl)
redis.call('SET', KEYS[2], ARGV[3], 'EX', tonumber(ARGV[2]))
return {1, remaining, ARGV[3]}
