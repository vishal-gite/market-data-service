package com.marketdata.calendar.event;

import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.observability.tracing.KafkaTraceHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class MarketStateEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(MarketStateEventPublisher.class);

    private final ApplicationEventPublisher applicationEventPublisher;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String systemEventsTopic;

    public MarketStateEventPublisher(
            ApplicationEventPublisher applicationEventPublisher,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            KafkaTopicProperties topicProperties
    ) {
        this.applicationEventPublisher = applicationEventPublisher;
        this.kafkaTemplate = kafkaTemplate;
        this.systemEventsTopic = topicProperties.systemEvents();
    }

    public void broadcastStateTransition(MarketStateTransitionEvent event) {
        log.info("MARKET TRANSITION [{}]: {} -> {} (TradingDay: {})",
                event.segment(), event.previousState(), event.newState(), event.tradingDate());

        // 1. In-process JVM Spring Event Dispatch
        applicationEventPublisher.publishEvent(event);

        // 2. Broadcast to Kafka topic for other microservices
        String partitionKey = event.segment().name();
        ProducerRecord<String, Object> record = new ProducerRecord<>(systemEventsTopic, partitionKey, event);
        KafkaTraceHeaders.add(record.headers(), null);
        kafkaTemplate.send(record)
                .whenComplete((res, ex) -> {
                    if (ex != null) {
                        log.error("Failed to broadcast market transition to Kafka topic: {}", systemEventsTopic, ex);
                    }
                });
    }
}