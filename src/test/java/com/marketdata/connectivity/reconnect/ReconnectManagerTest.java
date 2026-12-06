package com.marketdata.connectivity.reconnect;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.ConnectionStateManager;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression coverage for the Phase 1 fix preventing duplicate reconnect scheduling: a single
 * connect failure can legitimately be observed from two call sites (the state-change event
 * listener, and a caller's own exceptionally() handler on the same failed future). Without a
 * guard, both would call {@link ReconnectManager#scheduleReconnect}, doubling the reconnect
 * attempt count/backoff and risking two concurrent reconnect actions racing to open duplicate
 * sockets on the same {@link WebSocketConnection}.
 */
class ReconnectManagerTest {

    private final ConnectionStateManager stateManager =
            new ConnectionStateManager(event -> { });

    @Test
    void secondScheduleCallIsIgnoredWhileAReconnectIsAlreadyPending() throws InterruptedException {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setState(ConnectionState.FAILED);
        ReconnectManager manager = new ReconnectManager(stateManager);
        AtomicInteger invocationCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);

        manager.scheduleReconnect(connection, c -> {
            invocationCount.incrementAndGet();
            latch.countDown();
        });
        // Simulates the second call site observing the same failure before the backoff timer fires.
        manager.scheduleReconnect(connection, c -> invocationCount.incrementAndGet());

        assertTrue(latch.await(2, TimeUnit.SECONDS), "scheduled reconnect action should have run");
        // Allow any (incorrectly) second-scheduled timer to fire too, if the guard failed.
        Thread.sleep(200);

        assertEquals(1, connection.getReconnectCount(), "reconnect count must only be incremented once");
        assertEquals(1, invocationCount.get(), "reconnect action must only execute once for a single failure");
    }

    @Test
    void reconnectCanBeScheduledAgainAfterTheConnectionLeavesReconnectingState() throws InterruptedException {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setState(ConnectionState.FAILED);
        ReconnectManager manager = new ReconnectManager(stateManager);
        CountDownLatch firstAttempt = new CountDownLatch(1);

        manager.scheduleReconnect(connection, c -> {
            // Simulate the reconnect attempt itself failing again, transitioning back to FAILED.
            connection.setState(ConnectionState.FAILED);
            firstAttempt.countDown();
        });
        assertTrue(firstAttempt.await(2, TimeUnit.SECONDS));

        CountDownLatch secondAttempt = new CountDownLatch(1);
        manager.scheduleReconnect(connection, c -> secondAttempt.countDown());
        assertTrue(secondAttempt.await(3, TimeUnit.SECONDS), "a genuinely new failure must still be able to schedule a reconnect");

        assertEquals(2, connection.getReconnectCount());
    }

    @Test
    void genuinelyConcurrentScheduleCallsOnlyScheduleOneReconnect() throws InterruptedException {
        // Reproduces the TOCTOU race identified in review: two threads both observing the same
        // failed connection *before either has transitioned its state* must not both succeed in
        // scheduling a reconnect timer. Unlike the sequential test above (same thread, two calls),
        // this uses a CountDownLatch starting-gate to force genuinely simultaneous invocation.
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setState(ConnectionState.FAILED);
        ReconnectManager manager = new ReconnectManager(stateManager);
        AtomicInteger invocationCount = new AtomicInteger(0);
        CountDownLatch actionRan = new CountDownLatch(1);
        CountDownLatch startGate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Runnable call = () -> {
                try {
                    startGate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                manager.scheduleReconnect(connection, c -> {
                    invocationCount.incrementAndGet();
                    actionRan.countDown();
                });
            };
            pool.submit(call);
            pool.submit(call);
            startGate.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(2, TimeUnit.SECONDS));
            assertTrue(actionRan.await(2, TimeUnit.SECONDS));
            Thread.sleep(200);

            assertEquals(1, invocationCount.get(), "only one of the two concurrent callers may schedule a reconnect");
            assertEquals(1, connection.getReconnectCount());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void retryExhaustionTransitionsToSuspendedAndClearsThePendingFlagForFutureRecovery() throws InterruptedException {
        ApplicationProperties.Health health = new ApplicationProperties.Health(
                Duration.ofSeconds(15), Duration.ofMillis(1), Duration.ofMillis(5), 2
        );
        ApplicationProperties properties = propertiesWithHealth(health);
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setState(ConnectionState.FAILED);
        ReconnectManager manager = new ReconnectManager(stateManager, properties);

        // Attempts 1 and 2 are within the configured limit and run the action, which simulates the
        // real production flow where each failure re-triggers scheduleReconnect itself (mirroring
        // WebSocketConnectionManagerImpl's state-change listener / exceptionally() handler).
        CountDownLatch attempt1 = new CountDownLatch(1);
        manager.scheduleReconnect(connection, c -> {
            connection.setState(ConnectionState.FAILED);
            attempt1.countDown();
        });
        assertTrue(attempt1.await(2, TimeUnit.SECONDS), "attempt #1 should execute");

        CountDownLatch attempt2 = new CountDownLatch(1);
        manager.scheduleReconnect(connection, c -> {
            connection.setState(ConnectionState.FAILED);
            attempt2.countDown();
        });
        assertTrue(attempt2.await(2, TimeUnit.SECONDS), "attempt #2 should execute");

        // Attempt #3 exceeds maxAttempts(2): must suspend synchronously (no timer, action never runs).
        AtomicInteger thirdActionRan = new AtomicInteger(0);
        manager.scheduleReconnect(connection, c -> thirdActionRan.incrementAndGet());

        assertEquals(ConnectionState.SUSPENDED, connection.getState(),
                "exhausting the configured retry limit must suspend the connection rather than retry forever");
        assertEquals(0, thirdActionRan.get(), "the action must not run once attempts are exhausted");

        // The pending-reconnect claim must be released on exhaustion: production manual recovery
        // (operator forceReconnect / fresh Kite session authentication) bypasses ReconnectManager
        // entirely by calling WebSocketClient#connect directly, but if that attempt itself later
        // fails, its own exceptionally() handler calls scheduleReconnect again - this must not be
        // silently swallowed by a stale "pending" flag left over from the exhausted auto-retry loop.
        assertTrue(connection.tryMarkReconnectPending(),
                "the pending-reconnect flag must be cleared after exhaustion so a future failure can schedule again");
    }

    private static ApplicationProperties propertiesWithHealth(ApplicationProperties.Health health) {
        return new ApplicationProperties(
                new ApplicationProperties.Provider("kite", new ApplicationProperties.Kite(
                        "key", "secret", "http://localhost/callback", "encryption",
                        Duration.ofMinutes(30), 1, 1000, true, 3
                ), new ApplicationProperties.Dhan(false, "", "", "", "", "", 0,
                        false, "", "", 0, 0, "", "", false)),
                new ApplicationProperties.Ingestion(1, 1024, Duration.ofSeconds(5), Duration.ofSeconds(2), 256, Duration.ofMillis(50)),
                new ApplicationProperties.Buffer(500, Duration.ofSeconds(1)),
                health,
                new ApplicationProperties.Historical(
                        true,
                        "minute",
                        new ApplicationProperties.Underlying(true),
                        new ApplicationProperties.Options(true, java.util.List.of("NIFTY", "BANKNIFTY")),
                        new ApplicationProperties.Futures(true),
                        new ApplicationProperties.Backfill(50, 2, 3, 2)
                )
        );
    }
}
