package com.pingwenchao.ledgerflow.exception;

/**
 * Marker exception for deterministically malformed/invalid Kafka records that
 * must be routed straight to the Dead Letter Queue (DLQ) without wasting retries.
 */
public class NonRetryablePoisonRecordException extends RuntimeException {

    public NonRetryablePoisonRecordException(String message) {
        super(message);
    }
}
