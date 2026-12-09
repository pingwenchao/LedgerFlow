package com.pingwenchao.ledgerflow.exception;

import org.springframework.http.HttpStatus;

public class IdempotencyConflictException extends LedgerException {

    public IdempotencyConflictException(String message) {
        super(HttpStatus.CONFLICT, "IDEMPOTENCY_KEY_CONFLICT", message);
    }
}
