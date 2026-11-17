package com.marketdata.historical.rateLimit;

import com.marketdata.config.application.ApplicationProperties;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Component
public class HistoricalRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(HistoricalRateLimiter.class);

    private final Bucket bucket;
    private final int configuredPermitsPerSec;

    public HistoricalRateLimiter(ApplicationProperties properties) {
        this.configuredPermitsPerSec = properties.provider().kite().historicalMaxRequestsPerSecond();

        // Hard rule: exactly configuredPermitsPerSec per 1 second
        Bandwidth limit = Bandwidth.classic(
                configuredPermitsPerSec,
                Refill.greedy(configuredPermitsPerSec, Duration.ofSeconds(1))
        );

        this.bucket = Bucket.builder().addLimit(limit).build();
        log.info("Initialized HistoricalRateLimiter with strict ceiling of {} calls/second", configuredPermitsPerSec);
    }

    /**
     * Blocks calling virtual thread until a permit is granted.
     */
    public void acquirePermit() {
        try {
            boolean consumed = bucket.asBlocking().tryConsume(1, 10);
            if (!consumed) {
                log.error("Rate limiter timeout: Waited >10 seconds for Historical API token permit");
                throw new RateLimitExhaustedException("Rate limiter timeout: Zerodha Historical API rate limit saturated");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RateLimitExhaustedException("Interrupted while awaiting rate limiter permit: " + e.getMessage());
        }
    }

    public boolean tryAcquire() {
        return bucket.tryConsume(1);
    }

    public long getAvailableTokens() {
        return bucket.getAvailableTokens();
    }
}