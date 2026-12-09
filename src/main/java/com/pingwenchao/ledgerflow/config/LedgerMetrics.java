package com.pingwenchao.ledgerflow.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

@Component
public class LedgerMetrics {

    private final MeterRegistry registry;
    private final Counter idempotentHits;
    private final Counter insufficientFunds;
    private final Counter microChargeSuccess;
    private final Counter microChargeRollback;
    private final Counter reconciliationAnomalies;
    private final Counter redisDriftRepaired;
    private final Counter redisSyncErrors;
    private final Timer microChargeLatency;

    public LedgerMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.idempotentHits = Counter.builder("ledger_idempotency_hit_total")
                .description("Total idempotent replay hits across write endpoints")
                .register(registry);
        this.insufficientFunds = Counter.builder("ledger_insufficient_funds_total")
                .description("Total rejected debits/holds due to insufficient balance")
                .register(registry);
        this.microChargeSuccess = Counter.builder("ledger_micro_charge_success_total")
                .description("Total successful Redis Lua micro-charge pre-deductions")
                .register(registry);
        this.microChargeRollback = Counter.builder("ledger_micro_charge_rollback_total")
                .description("Total Redis Lua compensations due to Kafka publish failure")
                .register(registry);
        this.reconciliationAnomalies = Counter.builder("ledger_reconciliation_anomaly_total")
                .description("Total reconciliation balance discrepancies detected")
                .register(registry);
        this.redisDriftRepaired = Counter.builder("ledger_redis_drift_repaired_total")
                .description("Total persistent Redis-vs-MySQL balance drifts repaired by reconciliation")
                .register(registry);
        this.redisSyncErrors = Counter.builder("ledger_redis_sync_error_total")
                .description("Total post-commit Redis cache sync failures deferred to reconciliation self-healing")
                .register(registry);
        this.microChargeLatency = Timer.builder("ledger_micro_charge_latency")
                .description("Latency of high-frequency micro-charge endpoint")
                .publishPercentileHistogram()
                .register(registry);
    }

    public void recordTx(String txType) {
        Counter.builder("ledger_tx_posted_total")
                .tag("tx_type", txType)
                .register(registry)
                .increment();
    }

    public void recordIdempotentHit() {
        idempotentHits.increment();
    }

    public void recordInsufficientFunds() {
        insufficientFunds.increment();
    }

    public void recordMicroChargeSuccess() {
        microChargeSuccess.increment();
    }

    public void recordMicroChargeLatency(long nanos) {
        microChargeLatency.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordMicroChargeRollback() {
        microChargeRollback.increment();
    }

    public void recordReconciliationAnomalies(int count) {
        if (count > 0) {
            reconciliationAnomalies.increment(count);
        }
    }

    public void recordRedisDriftRepaired(int count) {
        if (count > 0) {
            redisDriftRepaired.increment(count);
        }
    }

    public void recordRedisSyncError() {
        redisSyncErrors.increment();
    }
}
