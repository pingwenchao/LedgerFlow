package com.pingwenchao.ledgerflow.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.Instant;

/**
 * Append-Only Double-Entry Ledger Journal Line.
 * Immutable by design: no mutation setters are exposed after creation.
 */
@Entity
@Table(name = "ledger_entries")
public class LedgerEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "tx_id", nullable = false, updatable = false)
    private Long txId;

    @Column(name = "account_id", nullable = false, updatable = false)
    private Long accountId;

    @Enumerated(EnumType.STRING)
    @Column(name = "bucket", nullable = false, updatable = false, length = 16)
    private BucketType bucket;

    @Enumerated(EnumType.STRING)
    @Column(name = "direction", nullable = false, updatable = false, columnDefinition = "ENUM('DEBIT','CREDIT')")
    private EntryDirection direction;

    @Column(name = "amount", nullable = false, updatable = false)
    private long amount;

    @Column(name = "balance_after", nullable = false, updatable = false)
    private long balanceAfter;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected LedgerEntry() {
    }

    public LedgerEntry(
            Long txId,
            Long accountId,
            BucketType bucket,
            EntryDirection direction,
            long amount,
            long balanceAfter) {
        if (amount <= 0) {
            throw new IllegalArgumentException("LedgerEntry amount must be strictly positive");
        }
        this.txId = txId;
        this.accountId = accountId;
        this.bucket = bucket;
        this.direction = direction;
        this.amount = amount;
        this.balanceAfter = balanceAfter;
    }

    @PrePersist
    public void onCreate() {
        if (this.createdAt == null) {
            this.createdAt = Instant.now();
        }
    }

    public Long getId() {
        return id;
    }

    public Long getTxId() {
        return txId;
    }

    public Long getAccountId() {
        return accountId;
    }

    public BucketType getBucket() {
        return bucket;
    }

    public EntryDirection getDirection() {
        return direction;
    }

    public long getAmount() {
        return amount;
    }

    public long getBalanceAfter() {
        return balanceAfter;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
