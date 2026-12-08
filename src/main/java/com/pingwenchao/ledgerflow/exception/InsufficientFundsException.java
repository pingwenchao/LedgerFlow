package com.pingwenchao.ledgerflow.exception;

import org.springframework.http.HttpStatus;

public class InsufficientFundsException extends LedgerException {

    public InsufficientFundsException(String message) {
        super(HttpStatus.UNPROCESSABLE_ENTITY, "INSUFFICIENT_FUNDS", message);
    }
}
