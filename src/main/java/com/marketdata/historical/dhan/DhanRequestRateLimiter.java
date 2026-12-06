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
        // R4 fix: `maxRequestsPerSecond` defaults to 0 (a deliberate operator-policy gate --
        // see ApplicationProperties.Dhan javadoc) and ApplicationProperties already rejects
        // 0 via @AssertTrue isDhanHistoricalConfigurationValid() whenever historical-selection
        // is "dhan" through normal Spring Boot config-property binding. That check is not a
        // structural guarantee against this constructor itself being invoked directly with an
        // invalid value (e.g. from a test, or a future call site that builds ApplicationProperties
        // programmatically rather than via Spring binding) -- previously, requestsPerSecond <= 0
        // fell straight through to the division below and crashed with an opaque
        // ArithmeticException ("/ by zero") instead of a clear, actionable error. Guard here too,
        // defense-in-depth, so the failure mode is always an explicit IllegalStateException.
        if (requestsPerSecond < 1) {
            throw new IllegalStateException(
                    "Dhan historical rate limiter requires maxRequestsPerSecond >= 1 (was "
                            + requestsPerSecond + "); refusing to start rather than divide by zero. "
                            + "Set marketdata.provider.dhan.max-requests-per-second to a value between 1 and 5.");
        }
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
