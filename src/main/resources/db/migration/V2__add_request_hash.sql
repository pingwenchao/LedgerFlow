-- Add SHA-256 request payload fingerprint to enforce strict Idempotency-Key conflict detection (HTTP 409)
ALTER TABLE ledger_transactions
    ADD COLUMN request_hash VARCHAR(64) NULL AFTER reference_id;
