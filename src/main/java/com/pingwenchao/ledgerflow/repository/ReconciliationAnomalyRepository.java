package com.pingwenchao.ledgerflow.repository;

import com.pingwenchao.ledgerflow.domain.AnomalyStatus;
import com.pingwenchao.ledgerflow.domain.BucketType;
import com.pingwenchao.ledgerflow.domain.ReconciliationAnomaly;
import jakarta.persistence.LockModeType;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ReconciliationAnomalyRepository extends JpaRepository<ReconciliationAnomaly, Long> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM ReconciliationAnomaly a WHERE a.id = :id")
    Optional<ReconciliationAnomaly> findByIdForUpdate(@Param("id") Long id);

    Optional<ReconciliationAnomaly> findFirstByAccountIdAndBucketAndStatus(
            Long accountId, BucketType bucket, AnomalyStatus status);

    List<ReconciliationAnomaly> findByRunIdOrderByIdAsc(String runId);

    List<ReconciliationAnomaly> findByStatusOrderByIdAsc(AnomalyStatus status);
}
