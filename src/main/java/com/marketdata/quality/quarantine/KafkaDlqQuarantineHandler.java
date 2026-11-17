package com.marketdata.quality.quarantine;

import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.QuarantineEnvelope;
import com.marketdata.quality.model.ValidationSeverity;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLongArray;

@Component
public class KafkaDlqQuarantineHandler implements QuarantineHandler {

    private static final Logger log = LoggerFactory.getLogger(KafkaDlqQuarantineHandler.class);
    private static final long LOG_INTERVAL_MS = 60_000L;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String dlqTopic;
    private final AtomicLongArray lastReasonLogMillis = new AtomicLongArray(QualityViolationType.values().length);

    public KafkaDlqQuarantineHandler(
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.dlqTopic = topicProperties.qualityDlq();
    }

    @Override
    public void handleQuarantine(NormalizedTick tick, List<QualityViolationRecord> violations, String pipelineSource) {
        QuarantineEnvelope envelope = new QuarantineEnvelope(
                UUID.randomUUID(),
                tick.instrumentToken(),
                Instant.now(),
                tick,
                violations,
                pipelineSource
        );

        String partitionKey = String.valueOf(tick.instrumentToken());

        violations.stream().filter(v -> v.severity() == ValidationSeverity.CRITICAL).findFirst()
                .ifPresent(reason -> logQuarantineSample(tick, reason));

        // Async non-blocking write to Kafka DLQ
        ProducerRecord<String, Object> record = new ProducerRecord<>(dlqTopic, partitionKey, envelope);
        KafkaTraceHeaders.add(record.headers(), null);
        kafkaTemplate.send(record)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("FATAL: Failed to emit quarantined tick to Kafka DLQ! Token: {}", tick.instrumentToken(), ex);
                    }
                });
    }

    private void logQuarantineSample(NormalizedTick tick, QualityViolationRecord reason) {
        int index = reason.violationType().ordinal();
        long now = System.currentTimeMillis();
        long last = lastReasonLogMillis.get(index);
        if (last != 0 && now - last < LOG_INTERVAL_MS) {
            return;
        }
        if (!lastReasonLogMillis.compareAndSet(index, last, now)) {
            return;
        }
        log.warn("Quarantine sample reason={} instrumentToken={} observed={} threshold={} exchangeTimestamp={} timestampSource={} ingressTimestamp={} ingressDateIST={}",
                reason.violationType(), tick.instrumentToken(), reason.observedValue(), reason.thresholdValue(),
                tick.exchangeTimestamp(), tick.timestampSource(), tick.systemIngressTimestamp(),
                tick.systemIngressTimestamp().atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate());
    }
}