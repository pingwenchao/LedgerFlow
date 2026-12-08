-- ============================================================================
-- LedgerFlow V1 Schema: Strict Integer Minor Currency Units & Append-Only Ledger
-- All amounts are BIGINT (cents / minor units). Zero FLOAT/DOUBLE permitted.
-- ============================================================================

-- 1. Accounts Table (with optimistic locking version)
CREATE TABLE accounts (
    id                BIGINT PRIMARY KEY AUTO_INCREMENT,
    account_no        VARCHAR(64) NOT NULL UNIQUE,
    tenant_id         VARCHAR(64) NOT NULL,
    account_type      VARCHAR(24) NOT NULL,       -- USER_WALLET / PLATFORM_REVENUE / ESCROW_HOLD / SYSTEM_CLEARING
    currency          CHAR(3) NOT NULL DEFAULT 'CNY',
    available_balance BIGINT NOT NULL DEFAULT 0,
    frozen_balance    BIGINT NOT NULL DEFAULT 0,
    version           BIGINT NOT NULL DEFAULT 0,
    status            VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    created_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    CONSTRAINT chk_non_negative_avail CHECK (account_type = 'SYSTEM_CLEARING' OR available_balance >= 0),
    CONSTRAINT chk_non_negative_frozen CHECK (frozen_balance >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 2. Ledger Transactions Table (Global strong idempotency core)
CREATE TABLE ledger_transactions (
    id                BIGINT PRIMARY KEY AUTO_INCREMENT,
    tx_no             VARCHAR(64) NOT NULL UNIQUE,
    account_id        BIGINT NOT NULL,
    idempotency_key   VARCHAR(128) NOT NULL,
    tx_type           VARCHAR(24) NOT NULL,       -- DEPOSIT / HOLD / CAPTURE / RELEASE / REFUND / MICRO_CHARGE / ADJUSTMENT
    amount            BIGINT NOT NULL,
    refunded_amount   BIGINT NOT NULL DEFAULT 0,
    status            VARCHAR(24) NOT NULL DEFAULT 'POSTED', -- POSTED / REVERSED
    reference_id      VARCHAR(128),
    response_snapshot JSON,
    created_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_account_idempotency (account_id, idempotency_key),
    INDEX idx_tx_created (created_at),
    INDEX idx_tx_reference (reference_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 3. Double-Entry Ledger Entries Table (Append-Only immutable journal)
CREATE TABLE ledger_entries (
    id                BIGINT PRIMARY KEY AUTO_INCREMENT,
    tx_id             BIGINT NOT NULL,
    account_id        BIGINT NOT NULL,
    bucket            VARCHAR(16) NOT NULL DEFAULT 'AVAILABLE', -- AVAILABLE / FROZEN
    direction         ENUM('DEBIT', 'CREDIT') NOT NULL,       -- CREDIT=+increase, DEBIT=-decrease
    amount            BIGINT NOT NULL,
    balance_after     BIGINT NOT NULL,
    created_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT chk_positive_amount CHECK (amount > 0),
    INDEX idx_entries_account_bucket (account_id, bucket, id),
    INDEX idx_entries_tx (tx_id),
    CONSTRAINT fk_entries_tx FOREIGN KEY (tx_id) REFERENCES ledger_transactions(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 4. Pre-Authorization Holds State Machine Table (ACTIVE -> CAPTURED / RELEASED / EXPIRED)
CREATE TABLE holds (
    id                BIGINT PRIMARY KEY AUTO_INCREMENT,
    hold_no           VARCHAR(64) NOT NULL UNIQUE,
    account_id        BIGINT NOT NULL,
    original_amount   BIGINT NOT NULL,
    captured_amount   BIGINT NOT NULL DEFAULT 0,
    released_amount   BIGINT NOT NULL DEFAULT 0,
    status            VARCHAR(24) NOT NULL DEFAULT 'ACTIVE',
    expires_at        DATETIME(3) NOT NULL,
    version           BIGINT NOT NULL DEFAULT 0,
    created_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    INDEX idx_holds_status_exp (status, expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 5. Automated T+0 Reconciliation Anomalies & Compensation Table
CREATE TABLE reconciliation_anomalies (
    id                BIGINT PRIMARY KEY AUTO_INCREMENT,
    run_id            VARCHAR(64) NOT NULL,
    account_id        BIGINT NOT NULL,
    bucket            VARCHAR(16) NOT NULL,
    recorded_balance  BIGINT NOT NULL,
    computed_balance  BIGINT NOT NULL,
    diff_amount       BIGINT NOT NULL,
    status            VARCHAR(24) NOT NULL DEFAULT 'OPEN', -- OPEN / COMPENSATED / RESOLVED
    compensation_tx   VARCHAR(64),
    detected_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_recon_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Seed 16 Sharded System Counterparty Accounts (eliminates single-row lock contention on platform revenue/clearing!)
INSERT INTO accounts (account_no, tenant_id, account_type, currency, available_balance, frozen_balance, status)
VALUES
    ('SYS_CLEARING_CNY_00', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_01', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_02', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_03', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_04', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_05', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_06', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_07', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_08', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_09', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_10', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_11', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_12', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_13', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_14', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_CLEARING_CNY_15', 'SYSTEM', 'SYSTEM_CLEARING',  'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_00',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_01',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_02',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_03',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_04',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_05',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_06',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_07',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_08',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_09',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_10',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_11',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_12',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_13',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_14',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE'),
    ('SYS_REVENUE_CNY_15',  'SYSTEM', 'PLATFORM_REVENUE', 'CNY', 0, 0, 'ACTIVE');
