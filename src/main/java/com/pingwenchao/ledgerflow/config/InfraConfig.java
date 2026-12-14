package com.pingwenchao.ledgerflow.config;

import com.pingwenchao.ledgerflow.dto.MicroChargeEvent;
import com.pingwenchao.ledgerflow.exception.NonRetryablePoisonRecordException;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class InfraConfig {

    private static final int DLQ_PARTITIONS = 2;

    @Bean
    @SuppressWarnings("rawtypes")
    public DefaultRedisScript<List> preDeductRedisScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/pre_deduct.lua"));
        script.setResultType(List.class);
        return script;
    }

    @Bean
    @SuppressWarnings("rawtypes")
    public DefaultRedisScript<List> rollbackDeductRedisScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/rollback_deduct.lua"));
        script.setResultType(List.class);
        return script;
    }

    @Bean
    @SuppressWarnings("rawtypes")
    public DefaultRedisScript<List> applyDeltaIfCachedRedisScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/apply_delta_if_cached.lua"));
        script.setResultType(List.class);
        return script;
    }

    @Bean
    @SuppressWarnings("rawtypes")
    public DefaultRedisScript<List> reserveIfCachedRedisScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/reserve_if_cached.lua"));
        script.setResultType(List.class);
        return script;
    }

    @Bean
    public DefaultRedisScript<Long> casSyncBalanceRedisScript() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/cas_sync_balance.lua"));
        script.setResultType(Long.class);
        return script;
    }

    @Bean
    public DefaultRedisScript<Long> releaseLockRedisScript() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/release_lock.lua"));
        script.setResultType(Long.class);
        return script;
    }

    @Bean
    public NewTopic microChargeTopic(LedgerProperties props) {
        return TopicBuilder.name(props.getKafka().getMicroChargeTopic())
                .partitions(4)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic microChargeDlqTopic(LedgerProperties props) {
        return TopicBuilder.name(props.getKafka().getMicroChargeDlqTopic())
                .partitions(DLQ_PARTITIONS)
                .replicas(1)
                .build();
    }

    @Bean
    public CommonErrorHandler kafkaBatchErrorHandler(
            KafkaTemplate<String, Object> kafkaTemplate,
            LedgerProperties props) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(
                        props.getKafka().getMicroChargeDlqTopic(),
                        Math.floorMod(record.partition(), DLQ_PARTITIONS)));
        // Retry transient failures 3 times (100ms interval) before DLQ; route deterministic
        // structural poison records straight to DLQ without wasting retries blocking the partition.
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(100L, 3L));
        errorHandler.addNotRetryableExceptions(NonRetryablePoisonRecordException.class);
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, MicroChargeEvent> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, MicroChargeEvent> consumerFactory,
            CommonErrorHandler kafkaBatchErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, MicroChargeEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.setConcurrency(4);
        factory.setCommonErrorHandler(kafkaBatchErrorHandler);
        return factory;
    }
}
