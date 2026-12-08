package com.pingwenchao.ledgerflow.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;

@Entity
@Table(name = "holds")
public class HoldRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "hold_no", nullable = false, unique = true, length = 64)
    private String holdNo;

    @Column(name = "account_id", nullable = false)
    private Long accountId;

    @Column(name = "original_amount", nullable = false)
    private long originalAmount;

    @Column(name = "captured_amount", nullable = false)
    private long capturedAmount = 0L;

    @Column(name = "released_amount", nullable = false)
    private long releasedAmount = 0L;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 24)
    private HoldStatus status = HoldStatus.ACTIVE;

    @Column(name = "expires_at", nullable = false)
    private Instant expiresAt;

    @Version
    @Column(name = "version", nullable = false)
    private Long version = 0L;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public HoldRecord() {
    }

    public HoldRecord(String holdNo, Long accountId, long originalAmount, Instant expiresAt) {
        this.holdNo = holdNo;
        this.accountId = accountId;
        this.originalAmount = originalAmount;
        this.expiresAt = expiresAt;
    }

    @PrePersist
    public void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    public void onUpdate() {
        this.updatedAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getHoldNo() {
        return holdNo;
    }

    public Long getAccountId() {
        return accountId;
    }

    public long getOriginalAmount() {
        return originalAmount;
    }

    public long getCapturedAmount() {
        return capturedAmount;
    }

    public void setCapturedAmount(long capturedAmount) {
        this.capturedAmount = capturedAmount;
    }

    public long getReleasedAmount() {
        return releasedAmount;
    }

    public void setReleasedAmount(long releasedAmount) {
        this.releasedAmount = releasedAmount;
    }

    public HoldStatus getStatus() {
        return status;
    }

    public void setStatus(HoldStatus status) {
        this.status = status;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    public Long getVersion() {
        return version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
