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

@Entity
@Table(name = "reconciliation_anomalies")
public class ReconciliationAnomaly {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false, length = 64)
    private String runId;

    @Column(name = "account_id", nullable = false)
    private Long accountId;

    @Enumerated(EnumType.STRING)
    @Column(name = "bucket", nullable = false, length = 16)
    private BucketType bucket;

    @Column(name = "recorded_balance", nullable = false)
    private long recordedBalance;

    @Column(name = "computed_balance", nullable = false)
    private long computedBalance;

    @Column(name = "diff_amount", nullable = false)
    private long diffAmount;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 24)
    private AnomalyStatus status = AnomalyStatus.OPEN;

    @Column(name = "compensation_tx", length = 64)
    private String compensationTx;

    @Column(name = "detected_at", nullable = false, updatable = false)
    private Instant detectedAt;

    public ReconciliationAnomaly() {
    }

    public ReconciliationAnomaly(
            String runId,
            Long accountId,
            BucketType bucket,
            long recordedBalance,
            long computedBalance) {
        this.runId = runId;
        this.accountId = accountId;
        this.bucket = bucket;
        this.recordedBalance = recordedBalance;
        this.computedBalance = computedBalance;
        this.diffAmount = recordedBalance - computedBalance;
    }

    @PrePersist
    public void onCreate() {
        if (this.detectedAt == null) {
            this.detectedAt = Instant.now();
        }
    }

    public Long getId() {
        return id;
    }

    public String getRunId() {
        return runId;
    }

    public Long getAccountId() {
        return accountId;
    }

    public BucketType getBucket() {
        return bucket;
    }

    public long getRecordedBalance() {
        return recordedBalance;
    }

    public long getComputedBalance() {
        return computedBalance;
    }

    public long getDiffAmount() {
        return diffAmount;
    }

    public void updateBalances(long recordedBalance, long computedBalance) {
        this.recordedBalance = recordedBalance;
        this.computedBalance = computedBalance;
        this.diffAmount = recordedBalance - computedBalance;
    }

    public AnomalyStatus getStatus() {
        return status;
    }

    public void setStatus(AnomalyStatus status) {
        this.status = status;
    }

    public String getCompensationTx() {
        return compensationTx;
    }

    public void setCompensationTx(String compensationTx) {
        this.compensationTx = compensationTx;
    }

    public Instant getDetectedAt() {
        return detectedAt;
    }
}
