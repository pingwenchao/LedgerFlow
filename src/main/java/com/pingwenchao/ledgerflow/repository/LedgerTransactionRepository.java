package com.pingwenchao.ledgerflow.repository;

import com.pingwenchao.ledgerflow.domain.LedgerTransaction;
import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface LedgerTransactionRepository extends JpaRepository<LedgerTransaction, Long> {

    Optional<LedgerTransaction> findByAccountIdAndIdempotencyKey(Long accountId, String idempotencyKey);

    Optional<LedgerTransaction> findByTxNo(String txNo);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT t FROM LedgerTransaction t WHERE t.txNo = :txNo")
    Optional<LedgerTransaction> findByTxNoForUpdate(@Param("txNo") String txNo);
}
