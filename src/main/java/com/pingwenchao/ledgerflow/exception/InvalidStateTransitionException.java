package com.pingwenchao.ledgerflow.exception;

import org.springframework.http.HttpStatus;

public class InvalidStateTransitionException extends LedgerException {

    public InvalidStateTransitionException(String message) {
        super(HttpStatus.CONFLICT, "INVALID_STATE_TRANSITION", message);
    }
}
