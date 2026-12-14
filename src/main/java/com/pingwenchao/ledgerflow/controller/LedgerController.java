package com.pingwenchao.ledgerflow.controller;

import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AnomalyItem;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.ReconciliationReportResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.RefundRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.MicroBillingService;
import com.pingwenchao.ledgerflow.service.ReconciliationService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class LedgerController {

    public static final String IDEMPOTENCY_HEADER = "Idempotency-Key";

    private final LedgerCoreService ledgerCoreService;
    private final MicroBillingService microBillingService;
    private final ReconciliationService reconciliationService;

    public LedgerController(
            LedgerCoreService ledgerCoreService,
            MicroBillingService microBillingService,
            ReconciliationService reconciliationService) {
        this.ledgerCoreService = ledgerCoreService;
        this.microBillingService = microBillingService;
        this.reconciliationService = reconciliationService;
    }

    @PostMapping("/accounts")
    public ResponseEntity<AccountResponse> createAccount(
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody CreateAccountRequest request) {
        LedgerCoreService.AccountCreationResult result = ledgerCoreService.createAccount(idempotencyKey, request);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(result.account());
    }

    @GetMapping("/accounts/{accountId}")
    public AccountResponse getAccount(@PathVariable Long accountId) {
        return ledgerCoreService.getAccount(accountId);
    }

    @PostMapping("/deposits")
    public TransactionResponse deposit(
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody DepositRequest request) {
        return ledgerCoreService.deposit(idempotencyKey, request);
    }

    @PostMapping("/charges/direct")
    public TransactionResponse directCharge(
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody DirectChargeRequest request) {
        return ledgerCoreService.directCharge(idempotencyKey, request);
    }

    @PostMapping("/holds")
    public HoldResponse createHold(
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody CreateHoldRequest request) {
        return ledgerCoreService.createHold(idempotencyKey, request);
    }

    @PostMapping("/holds/{holdNo}/capture")
    public HoldResponse captureHold(
            @PathVariable String holdNo,
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody CaptureHoldRequest request) {
        return ledgerCoreService.captureHold(holdNo, idempotencyKey, request);
    }

    @PostMapping("/holds/{holdNo}/release")
    public HoldResponse releaseHold(
            @PathVariable String holdNo,
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey) {
        return ledgerCoreService.releaseHold(holdNo, idempotencyKey);
    }

    @PostMapping("/refunds")
    public TransactionResponse refund(
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody RefundRequest request) {
        return ledgerCoreService.refund(idempotencyKey, request);
    }

    @PostMapping("/charges/micro")
    public MicroChargeResponse chargeMicro(
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey,
            @Valid @RequestBody MicroChargeRequest request) {
        return microBillingService.chargeMicro(idempotencyKey, request);
    }

    @PostMapping("/reconciliation/run")
    public ReconciliationReportResponse runReconciliation() {
        return reconciliationService.runReconciliation();
    }

    @PostMapping("/reconciliation/{anomalyId}/compensate")
    public AnomalyItem compensateAnomaly(
            @PathVariable Long anomalyId,
            @RequestHeader(IDEMPOTENCY_HEADER) String idempotencyKey) {
        return reconciliationService.compensateAnomaly(anomalyId, idempotencyKey);
    }
}
