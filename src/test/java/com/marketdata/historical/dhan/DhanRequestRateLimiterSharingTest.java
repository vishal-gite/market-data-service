package com.marketdata.historical.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Batch 4 / Task 2.5: verifies that a single {@link DhanRequestRateLimiter} instance enforces
 * one shared concurrency budget regardless of which logical "client" (historical candles vs.
 * rolling-options) is acquiring a permit -- the concrete fix for the pre-existing bug where
 * {@code DhanHistoricalClient} and {@code DhanRollingOptionClient} each built their own private
 * limiter, allowing their combined in-flight request count to silently exceed the configured
 * Dhan account budget.
 */
class DhanRequestRateLimiterSharingTest {

    private static ApplicationProperties properties(int maxConcurrentRequests) {
        ApplicationProperties base = HistoricalTestProperties.create();
        ApplicationProperties.Dhan baseDhan = base.provider().dhan();
        ApplicationProperties.Dhan dhanWithValidRateLimit = new ApplicationProperties.Dhan(
                baseDhan.enabled(), baseDhan.accessToken(), baseDhan.timestampUnit(), baseDhan.timestampEpoch(),
                baseDhan.intradayEndBoundary(), baseDhan.requestTimezone(), 5,
                baseDhan.liveFeedEnabled(), baseDhan.clientId(), baseDhan.websocketUrl(),
                baseDhan.maxWebsocketConnections(), baseDhan.maxTokensPerConnection(), baseDhan.subscriptionMode(),
                baseDhan.instrumentsUrl(), baseDhan.rollingOptionEnabled());
        return new ApplicationProperties(
                new ApplicationProperties.Provider(base.provider().historicalSelection(), base.provider().kite(), dhanWithValidRateLimit, base.provider().angelOne()),
                base.ingestion(), base.buffer(), base.health(),
                new ApplicationProperties.Historical(
                        base.historical().enabled(), base.historical().defaultInterval(),
                        base.historical().underlying(), base.historical().options(), base.historical().futures(),
                        new ApplicationProperties.Backfill(
                                base.historical().backfill().batchSize(),
                                maxConcurrentRequests,
                                base.historical().backfill().retryAttempts(),
                                base.historical().backfill().maxChunkDays()
                        )
                ));
    }

    @Test
    void oneSharedLimiterBoundsConcurrencyAcrossBothLogicalCallers() throws InterruptedException {
        DhanRequestRateLimiter sharedLimiter = new DhanRequestRateLimiter(properties(1));

        // Simulate DhanHistoricalClient holding the single permit.
        sharedLimiter.acquire();

        // Simulate DhanRollingOptionClient concurrently trying to acquire a permit on the SAME
        // shared instance: it must be blocked by the historical-client's outstanding permit,
        // proving the budget is shared rather than independent per client.
        AtomicInteger acquiredByRollingOptionCaller = new AtomicInteger(0);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch attempted = new CountDownLatch(1);
        try {
            executor.submit(() -> {
                attempted.countDown();
                sharedLimiter.acquire();
                acquiredByRollingOptionCaller.incrementAndGet();
                sharedLimiter.release();
            });
            assertTrue(attempted.await(2, TimeUnit.SECONDS));
            Thread.sleep(300);
            assertEquals(0, acquiredByRollingOptionCaller.get(),
                    "second caller must not acquire a permit while the first caller's permit is outstanding");

            sharedLimiter.release();
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            assertEquals(1, acquiredByRollingOptionCaller.get(),
                    "second caller must acquire the permit once it is released");
        } finally {
            executor.shutdownNow();
        }
    }
}
