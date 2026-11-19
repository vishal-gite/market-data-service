package com.marketdata.publishing.kafka;

import com.marketdata.publishing.metrics.PublishingMetricsRecorder;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * D1 regression coverage: a missing canonical instrument id must fall back to a
 * provider-qualified key (never the bare numeric token), so that unmapped
 * instruments from two different providers reaching this resolver in the future
 * cannot collide onto the same Kafka partition key.
 */
class PartitionKeyResolverTest {

    @Test
    void usesCanonicalIdWhenPresentWithoutRecordingFallback() {
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        EventMetadata metadata = EventMetadata.create(
                EventType.TICK_NORMALIZED, 738561L, "1234567890", "node-1", "CANON-NSE-RELIANCE");

        String key = PartitionKeyResolver.resolve(metadata, metrics);

        assertEquals("CANON-NSE-RELIANCE", key);
        verify(metrics, never()).recordCanonicalIdFallback();
    }

    @Test
    void fallsBackToProviderQualifiedTokenWhenCanonicalIdMissing() {
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        EventMetadata metadata = EventMetadata.create(
                EventType.TICK_NORMALIZED, 738561L, "1234567890", "node-1");

        String key = PartitionKeyResolver.resolve(metadata, metrics);

        assertEquals("kite:738561", key);
        verify(metrics).recordCanonicalIdFallback();
    }

    @Test
    void fallsBackToProviderQualifiedTokenWhenCanonicalIdBlank() {
        PublishingMetricsRecorder metrics = mock(PublishingMetricsRecorder.class);
        EventMetadata metadata = EventMetadata.create(
                EventType.TICK_NORMALIZED, 1L, "1234567890", "node-1", "   ");

        String key = PartitionKeyResolver.resolve(metadata, metrics);

        assertEquals("kite:1", key);
        verify(metrics).recordCanonicalIdFallback();
    }
}
