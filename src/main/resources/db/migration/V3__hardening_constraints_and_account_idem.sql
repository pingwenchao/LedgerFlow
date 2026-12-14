-- ============================================================================
-- LedgerFlow V3 Migration: Production Hardening Constraints & Account Idempotency
-- ============================================================================

-- 1. True Idempotency-Key persistence + SHA-256 payload fingerprint on POST /api/v1/accounts
ALTER TABLE accounts
    ADD COLUMN idempotency_key VARCHAR(128) NULL AFTER status,
    ADD COLUMN request_hash VARCHAR(64) NULL AFTER idempotency_key,
    ADD UNIQUE KEY uk_accounts_idempotency (idempotency_key);

-- 2. Database-level uniqueness guard preventing duplicate OPEN reconciliation anomalies
--    under multi-instance / concurrent execution (NULL when COMPENSATED or RESOLVED).
ALTER TABLE reconciliation_anomalies
    ADD COLUMN open_dedup_key VARCHAR(96)
        GENERATED ALWAYS AS (IF(status = 'OPEN', CONCAT(account_id, ':', bucket), NULL)) STORED,
    ADD UNIQUE KEY uk_recon_open_anomaly (open_dedup_key);
