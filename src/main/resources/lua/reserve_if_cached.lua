-- Atomically check and reserve balance from an existing Redis cache key for Path A debits/holds.
-- Prevents Path A (MySQL directCharge/createHold) from double-spending against in-flight Path B Kafka deductions.
-- KEYS[1]: balance key, e.g. ledger:bal:{accountId}
-- ARGV[1]: amount to reserve (integer > 0)
-- Return: {code, balance}
--   1 = RESERVED (key existed, sufficient balance; DECRBY applied, returns remaining balance)
--   0 = NOT_CACHED (key absent; caller relies on MySQL without creating a phantom cache entry)
--  -1 = INSUFFICIENT_FUNDS (key existed, balance < amount; returns current cached balance)

local bal = redis.call('GET', KEYS[1])
if not bal then
    return {0, 0}
end

local current = tonumber(bal)
local amount = tonumber(ARGV[1])
if current < amount then
    return {-1, current}
end

local remaining = redis.call('DECRBY', KEYS[1], amount)
return {1, remaining}
