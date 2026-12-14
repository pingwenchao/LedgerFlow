-- Atomic Compare-And-Swap (CAS) repair for Redis balance cache drift.
-- Only overwrites KEYS[1] if its current value still equals the expected drifted value ARGV[1],
-- ensuring reconciliation never clobbers concurrent live billing traffic.
-- KEYS[1]: balance key, e.g. ledger:bal:{accountId}
-- ARGV[1]: expected drifted balance observed during reconciliation
-- ARGV[2]: authoritative MySQL balance to sync
-- ARGV[3]: TTL in seconds (aligned with idempotency TTL, e.g. 86400 = 24 hours)
-- Return: 1 if swapped, 0 if key absent or modified concurrently

local current = redis.call('GET', KEYS[1])
if not current then
    return 0
end
if tonumber(current) == tonumber(ARGV[1]) then
    redis.call('SET', KEYS[1], ARGV[2], 'EX', tonumber(ARGV[3]))
    return 1
end
return 0
