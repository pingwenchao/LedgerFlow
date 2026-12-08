package com.pingwenchao.ledgerflow.dto;

import java.time.Instant;

public record MicroChargeEvent(
        String txNo,
        Long accountId,
        String idempotencyKey,
        long amount,
        String referenceId,
        Instant occurredAt,
        boolean simulatePoison) {

    public MicroChargeEvent(
            String txNo,
            Long accountId,
            String idempotencyKey,
            long amount,
            String referenceId,
            Instant occurredAt) {
        this(txNo, accountId, idempotencyKey, amount, referenceId, occurredAt, false);
    }
}
