package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Batch 5.3: Service 1 has no pre-existing Kafka consumer infrastructure at all (confirmed by
 * exhaustive search -- every topic in this module has only producers; consumption is done
 * exclusively by the separate flink-datalake Flink jobs). This is the first {@code
 * @KafkaListener} container factory added to the main Spring application, needed for the
 * correction-event reconciliation consumer (rem-4.5/{@code CandleCorrectionReconciliationConsumer}).
 *
 * <p>Mirrors {@code KafkaProducerConfig}'s convention of layering explicit settings on top of
 * Spring Boot's own {@code spring.kafka.*}-bound base properties (so operator-configured
 * TLS/SASL/bootstrap-servers settings are respected, not silently ignored). {@link
 * ErrorHandlingDeserializer} wraps {@link JsonDeserializer} so a malformed/unexpected-shape
 * record (e.g. a schema change) is delivered to the listener's error handler rather than
 * silently killing the consumer poll thread.</p>
 *
 * <p>Batch 5.7: the consumer factory registers a {@link MicrometerConsumerListener}, which binds
 * the underlying {@code kafka-clients} JMX metrics (including {@code records-lag-max}/consumer
 * lag per partition) into the existing {@link MeterRegistry} — no separate lag-tracking
 * mechanism or new observability platform needed.</p>
 */
@Configuration
public class KafkaConsumerConfig {

    private final ObjectMapper objectMapper;
    private final KafkaProperties kafkaProperties;
    private final MeterRegistry meterRegistry;

    public KafkaConsumerConfig(ObjectMapper objectMapper, KafkaProperties kafkaProperties, MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        this.kafkaProperties = kafkaProperties;
        this.meterRegistry = meterRegistry;
    }

    @Bean
    public ConsumerFactory<String, Object> correctionReconciliationConsumerFactory() {
        Map<String, Object> config = new HashMap<>(kafkaProperties.buildConsumerProperties());
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.marketdata.publishing.model,com.marketdata.candle.model");
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "com.marketdata.publishing.model.MarketEventEnvelope");
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        // Manual/explicit group-id (not derived from `spring.kafka.consumer.group-id`, which may
        // be unset in environments without any pre-existing consumer) -- distinct per logical
        // consumer so future consumers added to this module get independent offsets/lag tracking.
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "s1-correction-reconciliation");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        DefaultKafkaConsumerFactory<String, Object> factory = new DefaultKafkaConsumerFactory<>(config);
        factory.setValueDeserializer(new ErrorHandlingDeserializer<>(new JsonDeserializer<>(objectMapper)));
        factory.addListener(new MicrometerConsumerListener<>(meterRegistry));
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> correctionReconciliationContainerFactory(
            ConsumerFactory<String, Object> correctionReconciliationConsumerFactory
    ) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(correctionReconciliationConsumerFactory);
        // Manual ack: the listener must only advance the offset after upsertMarkStale has
        // durably committed, so a crash between consuming and persisting replays the event
        // rather than silently dropping it (consistent with the rem-4.5 durable-dedup design,
        // which makes redelivery of the same event a safe no-op either way).
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
