package com.marketdata.config.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfig {

    private final ObjectMapper objectMapper;
    private final KafkaProperties kafkaProperties;

    public KafkaProducerConfig(ObjectMapper objectMapper, KafkaProperties kafkaProperties) {
        this.objectMapper = objectMapper;
        this.kafkaProperties = kafkaProperties;
    }

    /**
     * Base property map for every producer factory below: Spring Boot's own
     * {@code spring.kafka.*} binding (bootstrap-servers, and -- critically --
     * {@code spring.kafka.security.*}/{@code spring.kafka.ssl.*}/{@code spring.kafka.sasl.*}/
     * {@code spring.kafka.properties.*} passthrough). Previously this class built its
     * config maps from scratch in Java and silently ignored all of those external
     * settings; any operator-configured TLS/SASL was never actually applied. Explicit
     * reliability/perf settings in each factory method below are applied AFTER this
     * base map and always take precedence over it.
     */
    private Map<String, Object> externallyConfiguredBaseProperties() {
        return new HashMap<>(kafkaProperties.buildProducerProperties());
    }

    @Bean
    @Primary
    public ProducerFactory<String, Object> tickProducerFactory() {
        Map<String, Object> config = externallyConfiguredBaseProperties();
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Low latency optimization for high volume tick streaming.
        // G8 fix: the Kafka client rejects enable.idempotence=true unless acks=all, so
        // idempotence cannot be added on top of acks=1 as previously configured. Since
        // every topic here is declared with replicas(1) (KafkaTopicConfig), acks=all has
        // no extra replication to wait for and is latency-equivalent to acks=1 in this
        // topology - so this removes the leader-failure data-loss and producer-retry
        // reordering risk (G8) at no measured latency cost. Revisit acks if replication
        // factor is ever raised for these topics.
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536); // 64 KB Batch
        config.put(ProducerConfig.LINGER_MS_CONFIG, 5);      // 5 ms wait window
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864L); // 64 MB producer buffer
        // Idempotent producer preserves per-partition ordering for up to 5 in-flight
        // requests (broker-enforced since Kafka 1.0 (KIP-185)), matching the previous
        // in-flight budget with no ordering risk.
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        // Phase 3: bound how long a single publish attempt (including internal retries)
        // may take before the producer gives up and surfaces a failure -- without this,
        // RETRIES_CONFIG=MAX_VALUE combined with a wedged broker could block a send
        // indefinitely instead of failing fast into the disk-spool fallback path.
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);

        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(config);
        factory.setValueSerializer(new JsonSerializer<>(objectMapper));
        return factory;
    }

    @Bean(name = "tickKafkaTemplate")
    @Primary
    public KafkaTemplate<String, Object> tickKafkaTemplate() {
        return new KafkaTemplate<>(tickProducerFactory());
    }

    @Bean
    public ProducerFactory<String, Object> durableProducerFactory() {
        Map<String, Object> config = externallyConfiguredBaseProperties();
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Maximum durability for finalized candles and critical system events
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        // Durable path tolerates a longer per-attempt budget than the tick path since it
        // already has a synchronous disk-spool fallback (PublishingDlqHandler) on failure.
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 60_000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 20_000);

        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(config);
        factory.setValueSerializer(new JsonSerializer<>(objectMapper));
        return factory;
    }

    @Bean(name = "durableKafkaTemplate")
    public KafkaTemplate<String, Object> durableKafkaTemplate() {
        return new KafkaTemplate<>(durableProducerFactory());
    }
}