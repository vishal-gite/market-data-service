package com.marketdata.observability.logging;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class JsonLinesEncoderTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void encodesJsonLineWithLeadingNumericTraceAndRedactsSecrets() throws Exception {
        ILoggingEvent event = event("1234567890");

        String encoded = new String(new JsonLinesEncoder().encode(event), StandardCharsets.UTF_8);
        JsonNode record = objectMapper.readTree(encoded);

        assertTrue(encoded.endsWith("\n"));
        assertEquals("traceId", record.fieldNames().next());
        assertEquals("1234567890", record.path("traceId").asText());
        assertEquals("INFO", record.path("level").asText());
        assertTrue(record.path("timestamp").asText().endsWith("Z"));
        assertFalse(encoded.contains("test-secret"));
        assertFalse(record.has("authorization"));
    }

    @Test
    void replacesInvalidTraceIdsWithAFormatValidPlaceholder() throws Exception {
        ILoggingEvent event = event("abc123");

        JsonNode record = objectMapper.readTree(
                new String(new JsonLinesEncoder().encode(event), StandardCharsets.UTF_8)
        );

        assertEquals("0000000000", record.path("traceId").asText());
    }

    @Test
    void preservesCorrelationFieldsAndExcludesVendorTraceContextFromLogFields() throws Exception {
        ILoggingEvent event = mock(ILoggingEvent.class);
        when(event.getMDCPropertyMap()).thenReturn(Map.of(
                MdcLoggingContext.KEY_TRACE_ID, "1234567890",
                "spanId", "0123456789abcdef",
                "parentSpanId", "fedcba9876543210",
                "traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
                MdcLoggingContext.KEY_TRACESTATE, "vendor=private-context",
                "baggage", "private-item=private-context",
                "instrumentToken", "42"
        ));
        when(event.getTimeStamp()).thenReturn(1_794_420_000_000L);
        when(event.getLevel()).thenReturn(Level.INFO);
        when(event.getFormattedMessage()).thenReturn("published");
        when(event.getLoggerName()).thenReturn("encoder-test");

        String encoded = new String(new JsonLinesEncoder().encode(event), StandardCharsets.UTF_8);
        JsonNode record = objectMapper.readTree(encoded);

        assertEquals("1234567890", record.path("traceId").asText());
        assertEquals("42", record.path("instrumentToken").asText());
        assertEquals("0123456789abcdef", record.path("spanId").asText());
        assertEquals("fedcba9876543210", record.path("parentSpanId").asText());
        assertTrue(record.has("traceparent"));
        assertFalse(record.has("tracestate"));
        assertFalse(record.has("baggage"));
        assertFalse(encoded.contains("private-context"));
    }

    private ILoggingEvent event(String traceId) {
        ILoggingEvent event = mock(ILoggingEvent.class);
        when(event.getMDCPropertyMap()).thenReturn(Map.of(
                MdcLoggingContext.KEY_TRACE_ID, traceId,
                "authorization", "Bearer test-secret",
                "spanId", "0123456789abcdef"
        ));
        when(event.getTimeStamp()).thenReturn(1_794_420_000_000L);
        when(event.getLevel()).thenReturn(Level.INFO);
        when(event.getFormattedMessage()).thenReturn("authorization: Bearer test-secret");
        when(event.getLoggerName()).thenReturn("encoder-test");
        return event;
    }
}
