-- Atomically apply a signed delta to an existing balance key without creating a phantom 0-based key.
-- KEYS[1]: balance key, e.g. ledger:bal:{accountId}
-- ARGV[1]: signed delta (integer, positive or negative)
-- Return: {applied (1 or 0), new_balance_or_0}

if redis.call('EXISTS', KEYS[1]) == 1 then
    local updated = redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))
    return {1, updated}
end
return {0, 0}
