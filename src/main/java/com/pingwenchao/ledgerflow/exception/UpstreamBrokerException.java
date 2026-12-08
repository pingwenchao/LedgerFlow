package com.pingwenchao.ledgerflow.exception;

import org.springframework.http.HttpStatus;

public class UpstreamBrokerException extends LedgerException {

    public UpstreamBrokerException(String message) {
        super(HttpStatus.SERVICE_UNAVAILABLE, "UPSTREAM_BROKER_UNAVAILABLE", message);
    }
}
