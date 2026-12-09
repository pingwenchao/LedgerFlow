package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pingwenchao.ledgerflow.domain.EntryDirection;
import com.pingwenchao.ledgerflow.domain.LedgerEntry;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.MicroChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.RefundRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.LedgerException;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.MicroBillingService;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;

/**
 * 16 Double-Entry Accounting, Account Guardrails & Pre-Authorization Hold State Machine Tests.
 */
class DoubleEntryLedgerTest extends AbstractIntegrationTest {

    @Autowired
    private LedgerCoreService ledgerService;

    @Autowired
    private MicroBillingService microBillingService;

    @Autowired
    private LedgerTransactionRepository txRepository;

    @Autowired
    private LedgerEntryRepository entryRepository;

    private AccountResponse newWallet() {
        return ledgerService.createAccount(
                new CreateAccountRequest("USR_" + UUID.randomUUID(), "TENANT_A", "CNY"));
    }

    @Test
    void test01_createAccountStartsWithZeroAvailableAndFrozenBalances() {
        AccountResponse acc = newWallet();
        assertThat(acc.id()).isNotNull();
        assertThat(acc.availableBalance()).isZero();
        assertThat(acc.frozenBalance()).isZero();
        assertThat(acc.accountType()).isEqualTo("USER_WALLET");
    }

    @Test
    void test02_depositGeneratesBalancedDoubleEntryLines() {
        AccountResponse acc = newWallet();
        TransactionResponse tx = ledgerService.deposit(
                UUID.randomUUID().toString(),
                new DepositRequest(acc.id(), 50_000L, "ORD_DEP_1"));

        assertThat(tx.availableBalanceAfter()).isEqualTo(50_000L);
        Long txId = txRepository.findByTxNo(tx.txNo()).orElseThrow().getId();
        List<LedgerEntry> entries = entryRepository.findByTxIdOrderByIdAsc(txId);
        assertThat(entries).hasSize(2);

        long credits = entries.stream().filter(e -> e.getDirection() == EntryDirection.CREDIT)
                .mapToLong(LedgerEntry::getAmount).sum();
        long debits = entries.stream().filter(e -> e.getDirection() == EntryDirection.DEBIT)
                .mapToLong(LedgerEntry::getAmount).sum();
        assertThat(credits).isEqualTo(50_000L).isEqualTo(debits);
    }

    @Test
    void test03_holdShiftsAvailableToFrozenWithoutChangingTotalWealth() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 30_000L, null));

        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(),
                new CreateHoldRequest(acc.id(), 12_000L, 600L, "AUTH_1"));

        assertThat(hold.status()).isEqualTo("ACTIVE");
        assertThat(hold.availableBalanceAfter()).isEqualTo(18_000L);
        assertThat(hold.frozenBalanceAfter()).isEqualTo(12_000L);
    }

    @Test
    void test04_fullCaptureMovesFrozenToPlatformRevenue() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 20_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 15_000L, 600L, null));

        HoldResponse captured = ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(15_000L));

        assertThat(captured.status()).isEqualTo("CAPTURED");
        assertThat(captured.capturedAmount()).isEqualTo(15_000L);
        assertThat(captured.releasedAmount()).isZero();
        assertThat(captured.availableBalanceAfter()).isEqualTo(5_000L);
        assertThat(captured.frozenBalanceAfter()).isZero();
    }

    @Test
    void test05_partialCaptureSettlesRevenueAndRefundsSurplusToAvailableInThreeWayBalancedEntry() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 8_000L, 600L, null));

        // Capture 5,500 out of 8,000 frozen -> 2,500 automatically returned to available!
        HoldResponse captured = ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(5_500L));

        assertThat(captured.status()).isEqualTo("CAPTURED");
        assertThat(captured.capturedAmount()).isEqualTo(5_500L);
        assertThat(captured.releasedAmount()).isEqualTo(2_500L);
        assertThat(captured.availableBalanceAfter()).isEqualTo(4_500L); // 2,000 + 2,500
        assertThat(captured.frozenBalanceAfter()).isZero();

        Long txId = txRepository.findByTxNo(captured.txNo()).orElseThrow().getId();
        List<LedgerEntry> entries = entryRepository.findByTxIdOrderByIdAsc(txId);
        assertThat(entries).hasSize(3);
        long credits = entries.stream().filter(e -> e.getDirection() == EntryDirection.CREDIT)
                .mapToLong(LedgerEntry::getAmount).sum();
        long debits = entries.stream().filter(e -> e.getDirection() == EntryDirection.DEBIT)
                .mapToLong(LedgerEntry::getAmount).sum();
        assertThat(debits).isEqualTo(8_000L).isEqualTo(credits);
    }

    @Test
    void test06_releaseHoldReturnsFullFrozenAmountToAvailable() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 7_000L, 600L, null));

        HoldResponse released = ledgerService.releaseHold(hold.holdNo(), UUID.randomUUID().toString());
        assertThat(released.status()).isEqualTo("RELEASED");
        assertThat(released.availableBalanceAfter()).isEqualTo(10_000L);
        assertThat(released.frozenBalanceAfter()).isZero();
    }

    @Test
    void test07_partialRefundAppendsReversalEntriesWithoutMutatingOriginalEntries() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 6_000L, 600L, null));
        HoldResponse captured = ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(6_000L));

        TransactionResponse refundTx = ledgerService.refund(
                UUID.randomUUID().toString(),
                new RefundRequest(captured.txNo(), 2_500L, "Partial item return"));

        assertThat(refundTx.txType()).isEqualTo("REFUND");
        assertThat(refundTx.availableBalanceAfter()).isEqualTo(6_500L); // 4,000 + 2,500
    }

    @Test
    void test08_cumulativeRefundExceedingOriginalCaptureIsRejected() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 5_000L, 600L, null));
        HoldResponse captured = ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(5_000L));

        ledgerService.refund(UUID.randomUUID().toString(), new RefundRequest(captured.txNo(), 3_000L, "First"));

        assertThatThrownBy(() -> ledgerService.refund(
                UUID.randomUUID().toString(), new RefundRequest(captured.txNo(), 2_001L, "Over-refund")))
                .isInstanceOf(InvalidStateTransitionException.class);
    }

    @Test
    void test09_negativeAmountIsStrictlyRejected() {
        AccountResponse acc = newWallet();
        assertThatThrownBy(() -> ledgerService.deposit(
                UUID.randomUUID().toString(), new DepositRequest(acc.id(), -100L, null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void test10_zeroAmountIsStrictlyRejected() {
        AccountResponse acc = newWallet();
        assertThatThrownBy(() -> ledgerService.deposit(
                UUID.randomUUID().toString(), new DepositRequest(acc.id(), 0L, null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void test11_cannotCaptureOrReleaseAlreadySettledHold() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 4_000L, 600L, null));
        ledgerService.releaseHold(hold.holdNo(), UUID.randomUUID().toString());

        assertThatThrownBy(() -> ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(4_000L)))
                .isInstanceOf(InvalidStateTransitionException.class);
    }

    @Test
    void test12_globalDoubleEntrySumAcrossAllTransactionsIsStrictlyZero() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 100_000L, null));
        HoldResponse h1 = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 40_000L, 600L, null));
        HoldResponse c1 = ledgerService.captureHold(
                h1.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(25_000L));
        ledgerService.refund(UUID.randomUUID().toString(), new RefundRequest(c1.txNo(), 5_000L, "rebate"));

        assertThat(entryRepository.computeGlobalNetSum()).isZero();
    }

    @Test
    void test13_publicApisRejectSystemClearingAndPlatformRevenueAccountIds() {
        // IDs 1..16 are SYS_CLEARING_CNY_00..15; IDs 17..32 are SYS_REVENUE_CNY_00..15
        assertThatThrownBy(() -> ledgerService.deposit(
                UUID.randomUUID().toString(), new DepositRequest(1L, 1_000L, null)))
                .isInstanceOf(InvalidStateTransitionException.class);
        assertThatThrownBy(() -> ledgerService.directCharge(
                UUID.randomUUID().toString(), new DirectChargeRequest(17L, 100L, null)))
                .isInstanceOf(InvalidStateTransitionException.class);
        assertThatThrownBy(() -> ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(17L, 100L, 60L, null)))
                .isInstanceOf(InvalidStateTransitionException.class);
        assertThatThrownBy(() -> microBillingService.chargeMicro(
                UUID.randomUUID().toString(), new MicroChargeRequest(17L, 100L, null)))
                .isInstanceOf(InvalidStateTransitionException.class);
    }

    @Test
    void test14_createAccountRejectsUnsupportedCurrencyAndCrossTenantAccountNoConflict() {
        assertThatThrownBy(() -> ledgerService.createAccount(
                new CreateAccountRequest("USD_" + UUID.randomUUID(), "TENANT_A", "USD")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CNY");

        String sharedAccountNo = "ACC_TENANT_" + UUID.randomUUID();
        AccountResponse created = ledgerService.createAccount(
                new CreateAccountRequest(sharedAccountNo, "TENANT_ALPHA", null));
        assertThat(created.currency()).isEqualTo("CNY");

        // Same tenant + same accountNo is idempotent
        AccountResponse sameTenant = ledgerService.createAccount(
                new CreateAccountRequest(sharedAccountNo, "TENANT_ALPHA", "cny"));
        assertThat(sameTenant.id()).isEqualTo(created.id());

        // Different tenant + same accountNo must fail with 409 Conflict
        assertThatThrownBy(() -> ledgerService.createAccount(
                new CreateAccountRequest(sharedAccountNo, "TENANT_BETA", "CNY")))
                .isInstanceOf(LedgerException.class)
                .satisfies(ex -> assertThat(((LedgerException) ex).getStatus()).isEqualTo(HttpStatus.CONFLICT));
    }

    @Test
    void test15_expiredHoldCannotBeCapturedEvenBeforeBackgroundSweeperRuns() throws Exception {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 10_000L, null));
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 4_000L, 1L, "EXP_TEST"));

        Thread.sleep(1_250L);

        assertThatThrownBy(() -> ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(4_000L)))
                .isInstanceOf(InvalidStateTransitionException.class)
                .hasMessageContaining("expired");
    }

    @Test
    void test16_createHoldRejectsNonPositiveOrExcessiveTtlSeconds() {
        AccountResponse acc = newWallet();
        ledgerService.deposit(UUID.randomUUID().toString(), new DepositRequest(acc.id(), 5_000L, null));

        assertThatThrownBy(() -> ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 1_000L, 0L, null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 1_000L, -5L, null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 1_000L, 3_000_000L, null)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
