package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.rateLimit.RateLimitExhaustedException;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;

import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

final class DhanRequestRateLimiter {
    private final Bucket bucket;
    private final Semaphore concurrency;

    DhanRequestRateLimiter(ApplicationProperties properties) {
        int requestsPerSecond = properties.provider().dhan().maxRequestsPerSecond();
        long minimumSpacingNanos = (1_000_000_000L + requestsPerSecond - 1) / requestsPerSecond;
        bucket = Bucket.builder().addLimit(Bandwidth.classic(1,
                Refill.greedy(1, Duration.ofNanos(minimumSpacingNanos)))).build();
        concurrency = new Semaphore(properties.historical().backfill().maxConcurrentRequests());
    }

    void acquire() {
        boolean acquired = false;
        try {
            if (!concurrency.tryAcquire(10, TimeUnit.SECONDS)) {
                throw new RateLimitExhaustedException("Dhan historical concurrency limit timed out");
            }
            acquired = true;
            if (!bucket.asBlocking().tryConsume(1, TimeUnit.SECONDS.toNanos(10))) {
                concurrency.release();
                acquired = false;
                throw new RateLimitExhaustedException("Dhan historical rate limit timed out");
            }
        } catch (InterruptedException interrupted) {
            if (acquired) concurrency.release();
            Thread.currentThread().interrupt();
            throw new RateLimitExhaustedException("Interrupted while awaiting Dhan historical request capacity");
        }
    }

    void release() {
        concurrency.release();
    }
}
