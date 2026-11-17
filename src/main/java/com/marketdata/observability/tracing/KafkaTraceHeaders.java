package com.marketdata.observability.tracing;

import com.marketdata.observability.logging.MdcLoggingContext;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;

public final class KafkaTraceHeaders {

    private static final String TRACE_ID_HEADER = "trace-id";
    private static final String TRACEPARENT_HEADER = "traceparent";
    private static final String TRACESTATE_HEADER = "tracestate";
    private static final SecureRandom RANDOM = new SecureRandom();

    private KafkaTraceHeaders() {}

    public static void add(Headers headers, String requestedTraceId) {
        String activeTraceId = MDC.get(MdcLoggingContext.KEY_TRACE_ID);
        String traceId = isUsableTraceId(requestedTraceId)
                ? requestedTraceId
                : isUsableTraceId(activeTraceId) ? activeTraceId : null;
        if (traceId == null) {
            headers.add(new RecordHeader(
                    TRACEPARENT_HEADER,
                    newRootTraceparent().getBytes(StandardCharsets.US_ASCII)
            ));
            return;
        }

        boolean continuingActiveContext = traceId.equals(activeTraceId);
        String spanId = continuingActiveContext ? MDC.get("spanId") : null;
        if (spanId == null || !spanId.matches("[0-9a-f]{16}") || spanId.matches("0{16}")) {
            spanId = TraceContext.startNew(traceId).spanId();
        }

        headers.add(new RecordHeader(TRACE_ID_HEADER, traceId.getBytes(StandardCharsets.US_ASCII)));
        headers.add(new RecordHeader(
                TRACEPARENT_HEADER,
                TraceContext.traceparent(traceId, spanId).getBytes(StandardCharsets.US_ASCII)
        ));

        String traceState = continuingActiveContext ? MDC.get(MdcLoggingContext.KEY_TRACESTATE) : null;
        if (isValidTraceState(traceState)) {
            headers.add(new RecordHeader(TRACESTATE_HEADER, traceState.getBytes(StandardCharsets.US_ASCII)));
        }
    }

    private static boolean isUsableTraceId(String traceId) {
        return NumericTraceIdAllocator.isValid(traceId) && Long.parseLong(traceId) != 0;
    }

    private static String newRootTraceparent() {
        return "00-%s-%s-01".formatted(randomHex(16), randomHex(8));
    }

    private static String randomHex(int byteCount) {
        byte[] value = new byte[byteCount];
        do {
            RANDOM.nextBytes(value);
        } while (allZeroes(value));
        return HexFormat.of().formatHex(value);
    }

    private static boolean allZeroes(byte[] value) {
        for (byte current : value) {
            if (current != 0) {
                return false;
            }
        }
        return true;
    }

    static boolean isValidTraceState(String traceState) {
        if (traceState == null || traceState.isEmpty() || traceState.length() > 512) {
            return false;
        }
        String[] members = traceState.split(",", -1);
        if (members.length > 32) {
            return false;
        }
        Set<String> keys = new HashSet<>();
        for (String member : members) {
            String trimmed = member.trim();
            if (!trimmed.equals(member)) {
                return false;
            }
            int equals = member.indexOf('=');
            if (equals <= 0 || equals != member.lastIndexOf('=')) {
                return false;
            }
            String key = member.substring(0, equals);
            String value = member.substring(equals + 1);
            if (!isValidTraceStateKey(key) || !keys.add(key) || value.isEmpty()
                    || value.length() > 256 || value.charAt(0) == ' '
                    || value.charAt(value.length() - 1) == ' ') {
                return false;
            }
            for (int i = 0; i < value.length(); i++) {
                char character = value.charAt(i);
                if (character < 0x20 || character > 0x7e || character == ',' || character == '=') {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean isValidTraceStateKey(String key) {
        String[] tenantParts = key.split("@", -1);
        if (tenantParts.length == 1) {
            return tenantParts[0].matches("[a-z][a-z0-9_*/-]{0,255}");
        }
        return tenantParts.length == 2
                && tenantParts[0].matches("[a-z0-9][a-z0-9_*/-]{0,240}")
                && tenantParts[1].matches("[a-z][a-z0-9_*/-]{0,13}");
    }
}
