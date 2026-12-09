package com.pingwenchao.ledgerflow.repository;

import com.pingwenchao.ledgerflow.domain.LedgerEntry;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, Long> {

    List<LedgerEntry> findByTxIdOrderByIdAsc(Long txId);

    List<LedgerEntry> findByAccountIdOrderByIdAsc(Long accountId);

    @Query(
            value = "SELECT COALESCE(SUM(CASE WHEN direction='CREDIT' THEN amount ELSE -amount END), 0) FROM ledger_entries",
            nativeQuery = true)
    Long computeGlobalNetSum();

    @Query(
            value = """
                    SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount
                                             WHEN direction = 'DEBIT'  THEN -amount ELSE 0 END), 0)
                    FROM ledger_entries
                    WHERE account_id = :accountId AND bucket = :bucket
                    """,
            nativeQuery = true)
    Long computeAccountBucketNetBalance(@Param("accountId") Long accountId, @Param("bucket") String bucket);

    interface AccountReconciliationProjection {
        Long getAccountId();

        Long getRecordedAvail();

        Long getComputedAvail();

        Long getRecordedFrozen();

        Long getComputedFrozen();
    }

    @Query(
            value = """
                    SELECT a.id AS accountId,
                           a.available_balance AS recordedAvail,
                           COALESCE(SUM(CASE WHEN e.bucket='AVAILABLE' AND e.direction='CREDIT' THEN e.amount
                                             WHEN e.bucket='AVAILABLE' AND e.direction='DEBIT'  THEN -e.amount ELSE 0 END), 0) AS computedAvail,
                           a.frozen_balance AS recordedFrozen,
                           COALESCE(SUM(CASE WHEN e.bucket='FROZEN' AND e.direction='CREDIT' THEN e.amount
                                             WHEN e.bucket='FROZEN' AND e.direction='DEBIT'  THEN -e.amount ELSE 0 END), 0) AS computedFrozen
                    FROM accounts a
                    LEFT JOIN ledger_entries e ON a.id = e.account_id
                    GROUP BY a.id, a.available_balance, a.frozen_balance
                    HAVING recordedAvail <> computedAvail OR recordedFrozen <> computedFrozen
                    ORDER BY a.id ASC
                    """,
            nativeQuery = true)
    List<AccountReconciliationProjection> findDiscrepantAccounts();
}
