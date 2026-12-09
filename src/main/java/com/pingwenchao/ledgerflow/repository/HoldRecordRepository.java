package com.pingwenchao.ledgerflow.repository;

import com.pingwenchao.ledgerflow.domain.HoldRecord;
import com.pingwenchao.ledgerflow.domain.HoldStatus;
import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface HoldRecordRepository extends JpaRepository<HoldRecord, Long> {

    Optional<HoldRecord> findByHoldNo(String holdNo);

    /**
     * Current-read row lock (SELECT ... FOR UPDATE) that serializes concurrent
     * HOLD state transitions (capture / release / expire) on the same hold.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT h FROM HoldRecord h WHERE h.holdNo = :holdNo")
    Optional<HoldRecord> findByHoldNoForUpdate(@Param("holdNo") String holdNo);

    @Query("SELECT h FROM HoldRecord h WHERE h.status = :status AND h.expiresAt <= :now AND h.id > :afterId ORDER BY h.id ASC")
    List<HoldRecord> findExpiredHoldsAfterId(
            @Param("status") HoldStatus status,
            @Param("now") Instant now,
            @Param("afterId") Long afterId,
            Pageable pageable);
}
