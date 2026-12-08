package com.pingwenchao.ledgerflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AccountType;
import com.pingwenchao.ledgerflow.dto.ApiDtos.AccountResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CaptureHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateAccountRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.CreateHoldRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DepositRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.DirectChargeRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.HoldResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.ReconciliationReportResponse;
import com.pingwenchao.ledgerflow.dto.ApiDtos.RefundRequest;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.exception.InsufficientFundsException;
import com.pingwenchao.ledgerflow.exception.InvalidStateTransitionException;
import com.pingwenchao.ledgerflow.exception.LedgerException;
import com.pingwenchao.ledgerflow.exception.ResourceNotFoundException;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.service.LedgerCoreService;
import com.pingwenchao.ledgerflow.service.ReconciliationService;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * 12 High-Concurrency Zero-Overdraft & Optimistic Locking Race Tests.
 */
class ConcurrencyOverdraftTest extends AbstractIntegrationTest {

    @Autowired
    private LedgerCoreService ledgerService;

    @Autowired
    private ReconciliationService reconciliationService;

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private LedgerEntryRepository entryRepository;

    private AccountResponse fundedWallet(long initialCents) {
        AccountResponse acc = ledgerService.createAccount(
                new CreateAccountRequest("CONC_" + UUID.randomUUID(), "TENANT_A", "CNY"));
        if (initialCents > 0) {
            ledgerService.deposit(
                    UUID.randomUUID().toString(),
                    new DepositRequest(acc.id(), initialCents, "INIT"));
        }
        return ledgerService.getAccount(acc.id());
    }

    @Test
    void test01_hundredThreadsRaceToDebit1000YuanAt50YuanEach_Exact20SucceedAnd80FailZeroOverdraft()
            throws Exception {
        // 1,000.00 CNY = 100,000 cents; each charge = 5,000 cents -> exact 20 must succeed!
        AccountResponse acc = fundedWallet(100_000L);
        int threads = 100;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger insufficient = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ledgerService.directCharge(
                            UUID.randomUUID().toString(),
                            new DirectChargeRequest(acc.id(), 5_000L, null));
                    succeeded.incrementAndGet();
                } catch (InsufficientFundsException ex) {
                    insufficient.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(succeeded.get()).isEqualTo(20);
        assertThat(insufficient.get()).isEqualTo(80);
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isZero();
    }

    @Test
    void test02_hundredThreadsRaceToHold1000YuanAt50YuanEach_Exact20HoldsCreated() throws Exception {
        AccountResponse acc = fundedWallet(100_000L);
        int threads = 100;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger insufficient = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ledgerService.createHold(
                            UUID.randomUUID().toString(),
                            new CreateHoldRequest(acc.id(), 5_000L, 600L, null));
                    succeeded.incrementAndGet();
                } catch (InsufficientFundsException ex) {
                    insufficient.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(succeeded.get()).isEqualTo(20);
        assertThat(insufficient.get()).isEqualTo(80);
        AccountResponse after = ledgerService.getAccount(acc.id());
        assertThat(after.availableBalance()).isZero();
        assertThat(after.frozenBalance()).isEqualTo(100_000L);
    }

    @Test
    void test03_thirtyThreadsRaceToCaptureSameHold_ExactOneSucceeds() throws Exception {
        AccountResponse acc = fundedWallet(20_000L);
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 10_000L, 600L, null));

        int threads = 30;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger wins = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ledgerService.captureHold(
                            hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(8_000L));
                    wins.incrementAndGet();
                } catch (InvalidStateTransitionException ex) {
                    conflicts.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(20, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(wins.get()).isEqualTo(1);
        assertThat(conflicts.get()).isEqualTo(29);
        AccountResponse after = ledgerService.getAccount(acc.id());
        assertThat(after.availableBalance()).isEqualTo(12_000L);
        assertThat(after.frozenBalance()).isZero();
    }

    @Test
    void test04_thirtyThreadsRaceToReleaseSameHold_ExactOneSucceeds() throws Exception {
        AccountResponse acc = fundedWallet(15_000L);
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 10_000L, 600L, null));

        int threads = 30;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger wins = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ledgerService.releaseHold(hold.holdNo(), UUID.randomUUID().toString());
                    wins.incrementAndGet();
                } catch (InvalidStateTransitionException ex) {
                    conflicts.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(20, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(wins.get()).isEqualTo(1);
        assertThat(conflicts.get()).isEqualTo(29);
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(15_000L);
    }

    @Test
    void test05_twentyThreadsCaptureVsReleaseRaceOnSameHold_MutuallyExclusiveSingleWinner() throws Exception {
        AccountResponse acc = fundedWallet(10_000L);
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 10_000L, 600L, null));

        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger captured = new AtomicInteger();
        AtomicInteger released = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            final boolean doCapture = (i % 2 == 0);
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (doCapture) {
                        ledgerService.captureHold(
                                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(10_000L));
                        captured.incrementAndGet();
                    } else {
                        ledgerService.releaseHold(hold.holdNo(), UUID.randomUUID().toString());
                        released.incrementAndGet();
                    }
                } catch (InvalidStateTransitionException ignored) {
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(20, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(captured.get() + released.get()).isEqualTo(1);
        AccountResponse after = ledgerService.getAccount(acc.id());
        assertThat(after.frozenBalance()).isZero();
        assertThat(after.availableBalance()).isEqualTo(released.get() == 1 ? 10_000L : 0L);
    }

    @Test
    void test06_fortyThreadsConcurrentPartialRefundOnSingleTx_Exact10SucceedZeroOverRefund() throws Exception {
        AccountResponse acc = fundedWallet(10_000L);
        TransactionResponse charge = ledgerService.directCharge(
                UUID.randomUUID().toString(), new DirectChargeRequest(acc.id(), 10_000L, null));

        int threads = 40;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    ledgerService.refund(
                            UUID.randomUUID().toString(),
                            new RefundRequest(charge.txNo(), 1_000L, "concurrent-refund"));
                    ok.incrementAndGet();
                } catch (InvalidStateTransitionException ex) {
                    rejected.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(ok.get()).isEqualTo(10);
        assertThat(rejected.get()).isEqualTo(30);
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(10_000L);
    }

    @Test
    void test07_sixtyThreadsMixedDepositHoldChargeOnHotspotWallet_ZeroDeadlocksAnd100PercentReconciled()
            throws Exception {
        AccountResponse acc = fundedWallet(50_000L);
        int threads = 60;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            final int op = i % 3;
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (op == 0) {
                        ledgerService.deposit(
                                UUID.randomUUID().toString(), new DepositRequest(acc.id(), 1_000L, null));
                    } else if (op == 1) {
                        HoldResponse h = ledgerService.createHold(
                                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 800L, 600L, null));
                        ledgerService.captureHold(
                                h.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(500L));
                    } else {
                        ledgerService.directCharge(
                                UUID.randomUUID().toString(), new DirectChargeRequest(acc.id(), 900L, null));
                    }
                } catch (InsufficientFundsException ignored) {
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        ReconciliationReportResponse recon = reconciliationService.runReconciliation();
        assertThat(recon.globalBalanced()).isTrue();
        assertThat(recon.anomalyCount()).isZero();
    }

    @Test
    void test08_multiAccountConcurrentDepositsAndChargesResolveSystemAccountCasCleanly() throws Exception {
        List<AccountResponse> wallets = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            wallets.add(fundedWallet(10_000L));
        }

        int threads = 40;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            final AccountResponse target = wallets.get(i % wallets.size());
            final boolean isDeposit = ((i / wallets.size()) % 2 == 0);
            futures.add(pool.submit(() -> {
                if (isDeposit) {
                    ledgerService.deposit(
                            UUID.randomUUID().toString(), new DepositRequest(target.id(), 500L, null));
                } else {
                    ledgerService.directCharge(
                            UUID.randomUUID().toString(), new DirectChargeRequest(target.id(), 500L, null));
                }
            }));
        }
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        for (AccountResponse w : wallets) {
            assertThat(ledgerService.getAccount(w.id()).availableBalance()).isEqualTo(10_000L);
        }
    }

    @Test
    void test09_oneCentShortfallBoundaryStrictlyRejectsOverdraft() {
        AccountResponse acc = fundedWallet(999L);
        assertThatThrownBy(() -> ledgerService.directCharge(
                UUID.randomUUID().toString(), new DirectChargeRequest(acc.id(), 1_000L, null)))
                .isInstanceOf(InsufficientFundsException.class);
        assertThat(ledgerService.getAccount(acc.id()).availableBalance()).isEqualTo(999L);
    }

    @Test
    void test10_captureAmountExceedingFrozenHoldIsRejected() {
        AccountResponse acc = fundedWallet(10_000L);
        HoldResponse hold = ledgerService.createHold(
                UUID.randomUUID().toString(), new CreateHoldRequest(acc.id(), 3_000L, 600L, null));

        assertThatThrownBy(() -> ledgerService.captureHold(
                hold.holdNo(), UUID.randomUUID().toString(), new CaptureHoldRequest(3_001L)))
                .isInstanceOf(LedgerException.class);
        assertThat(ledgerService.getAccount(acc.id()).frozenBalance()).isEqualTo(3_000L);
    }

    @Test
    void test11_chargeAgainstNonExistentAccountThrowsNotFoundCleanly() {
        assertThatThrownBy(() -> ledgerService.directCharge(
                UUID.randomUUID().toString(), new DirectChargeRequest(999_999_999L, 100L, null)))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void test12_allUserAndRevenueAccountsRemainNonNegativeAndGlobalSumZeroAfterConcurrencySuite() {
        List<Account> all = accountRepository.findAll();
        for (Account a : all) {
            assertThat(a.getFrozenBalance()).isGreaterThanOrEqualTo(0L);
            if (a.getAccountType() != AccountType.SYSTEM_CLEARING) {
                assertThat(a.getAvailableBalance()).isGreaterThanOrEqualTo(0L);
            }
        }
        assertThat(entryRepository.computeGlobalNetSum()).isZero();
    }
}
