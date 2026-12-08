package com.pingwenchao.ledgerflow.repository;

import com.pingwenchao.ledgerflow.domain.AnomalyStatus;
import com.pingwenchao.ledgerflow.domain.ReconciliationAnomaly;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ReconciliationAnomalyRepository extends JpaRepository<ReconciliationAnomaly, Long> {

    List<ReconciliationAnomaly> findByRunIdOrderByIdAsc(String runId);

    List<ReconciliationAnomaly> findByStatusOrderByIdAsc(AnomalyStatus status);
}
