package com.marketdata.observability.tracing;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

@Component
public class NumericTraceIdAllocator {
    public static final String COUNTER_KEY = "market-platform:trace-id-counter:v1";
    private static final long RANGE_SIZE = 1024;
    private static final long MAX_ID = 9_999_999_999L;

    private final StringRedisTemplate redis;
    private final AtomicLong next = new AtomicLong(1);
    private volatile long end;

    public NumericTraceIdAllocator(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public synchronized String nextId() {
        if (next.get() > end) {
            Long reservedEnd = redis.opsForValue().increment(COUNTER_KEY, RANGE_SIZE);
            if (reservedEnd == null) {
                throw new IllegalStateException("Redis did not reserve a trace ID range");
            }
            long first = reservedEnd - RANGE_SIZE + 1;
            if (first < 1 || first > MAX_ID) {
                throw new IllegalStateException("The 10-digit trace ID namespace is exhausted");
            }
            end = Math.min(reservedEnd, MAX_ID);
            next.set(first);
        }
        long value = next.getAndIncrement();
        if (value > MAX_ID) {
            throw new IllegalStateException("The 10-digit trace ID namespace is exhausted");
        }
        return "%010d".formatted(value);
    }

    public static boolean isValid(String value) {
        return value != null && value.matches("[0-9]{10}");
    }
}
