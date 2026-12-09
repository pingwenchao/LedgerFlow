package com.pingwenchao.ledgerflow.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.time.Instant;
import java.util.List;

public final class ApiDtos {

    private ApiDtos() {
    }

    public record CreateAccountRequest(
            @NotBlank(message = "accountNo is required") String accountNo,
            @NotBlank(message = "tenantId is required") String tenantId,
            String currency) {
    }

    public record AccountResponse(
            Long id,
            String accountNo,
            String tenantId,
            String accountType,
            String currency,
            long availableBalance,
            long frozenBalance,
            Long version,
            String status) {
    }

    public record DepositRequest(
            @NotNull(message = "accountId is required") Long accountId,
            @Positive(message = "amount must be strictly positive minor units") long amount,
            String referenceId) {
    }

    public record DirectChargeRequest(
            @NotNull(message = "accountId is required") Long accountId,
            @Positive(message = "amount must be strictly positive minor units") long amount,
            String referenceId) {
    }

    public record CreateHoldRequest(
            @NotNull(message = "accountId is required") Long accountId,
            @Positive(message = "amount must be strictly positive minor units") long amount,
            Long ttlSeconds,
            String referenceId) {
    }

    public record CaptureHoldRequest(
            @Positive(message = "captureAmount must be strictly positive minor units") long captureAmount) {
    }

    public record RefundRequest(
            @NotBlank(message = "originalTxNo is required") String originalTxNo,
            @Positive(message = "refundAmount must be strictly positive minor units") long refundAmount,
            String reason) {
    }

    public record MicroChargeRequest(
            @NotNull(message = "accountId is required") Long accountId,
            @Positive(message = "amount must be strictly positive minor units") long amount,
            String referenceId) {
    }

    public record TransactionResponse(
            String txNo,
            Long accountId,
            String idempotencyKey,
            String txType,
            long amount,
            long availableBalanceAfter,
            long frozenBalanceAfter,
            String status,
            String referenceId,
            boolean idempotentReplay,
            Instant timestamp) {
    }

    public record HoldResponse(
            String holdNo,
            String txNo,
            Long accountId,
            long originalAmount,
            long capturedAmount,
            long releasedAmount,
            String status,
            long availableBalanceAfter,
            long frozenBalanceAfter,
            Instant expiresAt,
            boolean idempotentReplay) {
    }

    public record MicroChargeResponse(
            String txNo,
            Long accountId,
            String idempotencyKey,
            long amount,
            long remainingCachedBalance,
            String status,
            boolean idempotentReplay) {
    }

    public record AnomalyItem(
            Long id,
            String runId,
            Long accountId,
            String bucket,
            long recordedBalance,
            long computedBalance,
            long diffAmount,
            String status,
            String compensationTx) {
    }

    public record ReconciliationReportResponse(
            String runId,
            long globalLedgerNetSum,
            boolean globalBalanced,
            int anomalyCount,
            int redisDriftsRepaired,
            List<AnomalyItem> anomalies,
            Instant executedAt) {
    }
}
