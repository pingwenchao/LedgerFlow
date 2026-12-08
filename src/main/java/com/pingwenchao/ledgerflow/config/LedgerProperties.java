package com.pingwenchao.ledgerflow.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ledgerflow")
public class LedgerProperties {

    private long idempotencyTtlSeconds = 86400L;
    private long holdDefaultTtlSeconds = 900L;
    private int optimisticLockMaxRetries = 150;
    private KafkaProps kafka = new KafkaProps();

    public long getIdempotencyTtlSeconds() {
        return idempotencyTtlSeconds;
    }

    public void setIdempotencyTtlSeconds(long idempotencyTtlSeconds) {
        this.idempotencyTtlSeconds = idempotencyTtlSeconds;
    }

    public long getHoldDefaultTtlSeconds() {
        return holdDefaultTtlSeconds;
    }

    public void setHoldDefaultTtlSeconds(long holdDefaultTtlSeconds) {
        this.holdDefaultTtlSeconds = holdDefaultTtlSeconds;
    }

    public int getOptimisticLockMaxRetries() {
        return optimisticLockMaxRetries;
    }

    public void setOptimisticLockMaxRetries(int optimisticLockMaxRetries) {
        this.optimisticLockMaxRetries = optimisticLockMaxRetries;
    }

    public KafkaProps getKafka() {
        return kafka;
    }

    public void setKafka(KafkaProps kafka) {
        this.kafka = kafka;
    }

    public static class KafkaProps {
        private String microChargeTopic = "ledger.micro.charges";
        private String microChargeDlqTopic = "ledger.micro.charges.dlq";

        public String getMicroChargeTopic() {
            return microChargeTopic;
        }

        public void setMicroChargeTopic(String microChargeTopic) {
            this.microChargeTopic = microChargeTopic;
        }

        public String getMicroChargeDlqTopic() {
            return microChargeDlqTopic;
        }

        public void setMicroChargeDlqTopic(String microChargeDlqTopic) {
            this.microChargeDlqTopic = microChargeDlqTopic;
        }
    }
}
