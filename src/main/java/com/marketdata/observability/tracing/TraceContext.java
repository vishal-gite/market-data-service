package com.marketdata.observability.tracing;

import java.time.Instant;
import java.security.SecureRandom;

public record TraceContext(
        String traceId,
        String spanId,
        long startNanos,
        Instant startTimestamp
) {
    private static final SecureRandom RANDOM = new SecureRandom();

    public static TraceContext startNew(String traceId) {
        requireValid(traceId);
        String spanId;
        do {
            spanId = "%016x".formatted(RANDOM.nextLong());
        } while (spanId.matches("0{16}"));
        return new TraceContext(
                traceId,
                spanId,
                System.nanoTime(),
                Instant.now()
        );
    }

    public static TraceContext fromExisting(String traceId) {
        return startNew(traceId);
    }

    private static void requireValid(String traceId) {
        if (!NumericTraceIdAllocator.isValid(traceId)) {
            throw new IllegalArgumentException("traceId must contain exactly 10 digits");
        }
    }

    public long getElapsedNanos() {
        return System.nanoTime() - startNanos;
    }

    public long getElapsedMicros() {
        return getElapsedNanos() / 1_000;
    }

    public String traceparent() {
        return traceparent(traceId, spanId);
    }

    public static String traceparent(String traceId, String spanId) {
        requireValid(traceId);
        if (Long.parseLong(traceId) == 0) {
            throw new IllegalArgumentException("traceId must not be all zeroes");
        }
        if (spanId == null || !spanId.matches("[0-9a-f]{16}") || spanId.matches("0{16}")) {
            throw new IllegalArgumentException("spanId must be a non-zero 16-character lowercase hex value");
        }
        return "00-%032x-%s-01".formatted(Long.parseLong(traceId), spanId);
    }
}