package com.pingwenchao.ledgerflow.exception;

import org.springframework.http.HttpStatus;

public class ResourceNotFoundException extends LedgerException {

    public ResourceNotFoundException(String message) {
        super(HttpStatus.NOT_FOUND, "RESOURCE_NOT_FOUND", message);
    }
}
