package com.pingwenchao.ledgerflow.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;

public final class ApiDtos {

    /**
     * Maximum safe minor-unit transaction amount (2^53 - 1, JS Number.MAX_SAFE_INTEGER),
     * preventing signed 64-bit integer overflow across cumulative ledger mutations.
     */
    public static final long MAX_SAFE_AMOUNT = 9_007_199_254_740_991L;
    public static final long MAX_HOLD_TTL_SECONDS = 2_592_000L;

    private ApiDtos() {
    }

    public record CreateAccountRequest(
            @NotBlank(message = "accountNo is required")
            @Size(max = 64, message = "accountNo must not exceed 64 characters")
            String accountNo,
            @NotBlank(message = "tenantId is required")
            @Size(max = 64, message = "tenantId must not exceed 64 characters")
            String tenantId,
            @Size(max = 3, message = "currency must be a 3-letter ISO code")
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
            @NotNull(message = "accountId is required")
            Long accountId,
            @Positive(message = "amount must be strictly positive minor units")
            @Max(value = MAX_SAFE_AMOUNT, message = "amount exceeds maximum safe minor-unit limit")
            long amount,
            @Size(max = 128, message = "referenceId must not exceed 128 characters")
            String referenceId) {
    }

    public record DirectChargeRequest(
            @NotNull(message = "accountId is required")
            Long accountId,
            @Positive(message = "amount must be strictly positive minor units")
            @Max(value = MAX_SAFE_AMOUNT, message = "amount exceeds maximum safe minor-unit limit")
            long amount,
            @Size(max = 128, message = "referenceId must not exceed 128 characters")
            String referenceId) {
    }

    public record CreateHoldRequest(
            @NotNull(message = "accountId is required")
            Long accountId,
            @Positive(message = "amount must be strictly positive minor units")
            @Max(value = MAX_SAFE_AMOUNT, message = "amount exceeds maximum safe minor-unit limit")
            long amount,
            @Min(value = 1, message = "ttlSeconds must be at least 1 second")
            @Max(value = MAX_HOLD_TTL_SECONDS, message = "ttlSeconds must not exceed 2592000 seconds (30 days)")
            Long ttlSeconds,
            @Size(max = 128, message = "referenceId must not exceed 128 characters")
            String referenceId) {
    }

    public record CaptureHoldRequest(
            @Positive(message = "captureAmount must be strictly positive minor units")
            @Max(value = MAX_SAFE_AMOUNT, message = "captureAmount exceeds maximum safe minor-unit limit")
            long captureAmount) {
    }

    public record RefundRequest(
            @NotBlank(message = "originalTxNo is required")
            @Size(max = 64, message = "originalTxNo must not exceed 64 characters")
            String originalTxNo,
            @Positive(message = "refundAmount must be strictly positive minor units")
            @Max(value = MAX_SAFE_AMOUNT, message = "refundAmount exceeds maximum safe minor-unit limit")
            long refundAmount,
            @Size(max = 128, message = "reason must not exceed 128 characters")
            String reason) {
    }

    public record MicroChargeRequest(
            @NotNull(message = "accountId is required")
            Long accountId,
            @Positive(message = "amount must be strictly positive minor units")
            @Max(value = MAX_SAFE_AMOUNT, message = "amount exceeds maximum safe minor-unit limit")
            long amount,
            @Size(max = 128, message = "referenceId must not exceed 128 characters")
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
