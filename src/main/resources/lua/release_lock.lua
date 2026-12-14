-- Atomic distributed lock release: delete key ONLY if current value matches owner token.
-- KEYS[1]: lock key, e.g. ledger:recon:lock
-- ARGV[1]: owner token
-- Return: 1 if released, 0 if not owned or already expired

if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
