package com.marketdata.observability.tracing;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaTraceHeadersTest {

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    void serializesW3cHeadersAndContinuesMatchingActiveContext() {
        MDC.put("traceId", "1234567890");
        MDC.put("spanId", "0123456789abcdef");
        MDC.put("tracestate", "vendor=value,other=state");
        RecordHeaders headers = new RecordHeaders();

        KafkaTraceHeaders.add(headers, "1234567890");

        assertEquals("1234567890", value(headers, "trace-id"));
        assertEquals("00-000000000000000000000000499602d2-0123456789abcdef-01",
                value(headers, "traceparent"));
        assertEquals("vendor=value,other=state", value(headers, "tracestate"));
    }

    @Test
    void doesNotReuseOrPropagateStateFromAnUnrelatedActiveTrace() {
        MDC.put("traceId", "1234567890");
        MDC.put("spanId", "0123456789abcdef");
        MDC.put("tracestate", "vendor=value");
        RecordHeaders headers = new RecordHeaders();

        KafkaTraceHeaders.add(headers, "1234567891");

        assertEquals("1234567891", value(headers, "trace-id"));
        String traceparent = value(headers, "traceparent");
        assertTrue(traceparent.matches("00-000000000000000000000000499602d3-[0-9a-f]{16}-01"));
        assertNotEquals("0123456789abcdef", traceparent.substring(36, 52));
        assertNull(headers.lastHeader("tracestate"));
    }

    @Test
    void omitsMalformedTracestateWithoutDroppingTraceparent() {
        MDC.put("traceId", "1234567890");
        MDC.put("spanId", "0123456789abcdef");
        MDC.put("tracestate", "vendor=value, vendor=duplicate");
        RecordHeaders headers = new RecordHeaders();

        KafkaTraceHeaders.add(headers, "1234567890");

        assertEquals("00-000000000000000000000000499602d2-0123456789abcdef-01",
                value(headers, "traceparent"));
        assertNull(headers.lastHeader("tracestate"));
    }

    @Test
    void createsValidW3cRootForEventsWithoutAnActiveNumericTrace() {
        RecordHeaders headers = new RecordHeaders();

        KafkaTraceHeaders.add(headers, null);

        assertTrue(value(headers, "traceparent").matches(
                "00-(?!0{32})[0-9a-f]{32}-(?!0{16})[0-9a-f]{16}-01"));
        assertNull(headers.lastHeader("trace-id"));
    }

    private String value(RecordHeaders headers, String name) {
        return new String(headers.lastHeader(name).value(), StandardCharsets.US_ASCII);
    }
}
