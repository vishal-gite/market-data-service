package com.marketdata.instrument.resolver;

import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryInstrumentResolverIdentityTest {

    @Test
    void reloadReplacesTokenIdentityAndMasterVersionTogether() {
        InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();
        UUID firstVersion = UUID.randomUUID();
        UUID nextVersion = UUID.randomUUID();
        Instrument first = instrument(firstVersion, "NIFTY26NOV22000CE");
        Instrument reusedToken = instrument(nextVersion, "NIFTY26DEC23000PE");

        resolver.reloadCache(List.of(first), List.of());
        assertEquals(first, resolver.resolveByToken(501).orElseThrow());
        assertEquals(firstVersion, resolver.getActiveMasterVersion());
        resolver.reloadCache(List.of(reusedToken), List.of());
        assertEquals(reusedToken, resolver.resolveByToken(501).orElseThrow());
        assertEquals(nextVersion, resolver.getActiveMasterVersion());
        assertNotEquals(first.tradingSymbol(), reusedToken.tradingSymbol());
        assertEquals(first.instrumentToken(), reusedToken.instrumentToken());
    }

    @Test
    void unchangedSymbolMayHaveDifferentMasterVersions() {
        Instrument first = instrument(UUID.randomUUID(), "NIFTY26NOV22000CE");
        Instrument refreshed = instrument(UUID.randomUUID(), "NIFTY26NOV22000CE");
        assertEquals(first.tradingSymbol(), refreshed.tradingSymbol());
        assertEquals(first.exchange(), refreshed.exchange());
        assertEquals(first.instrumentToken(), refreshed.instrumentToken());
        assertNotEquals(first.versionId(), refreshed.versionId());
    }

    @Test
    void reloadWaitsForSnapshotProtectedValidation() throws Exception {
        InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();
        Instrument first = instrument(UUID.randomUUID(), "FIRST");
        Instrument second = instrument(UUID.randomUUID(), "SECOND");
        resolver.reloadCache(List.of(first), List.of());
        var executor = Executors.newFixedThreadPool(2);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch reloading = new CountDownLatch(1);
        try {
            var validation = executor.submit(() -> resolver.withCurrentInstrument(501, current -> {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("timeout");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return current.orElseThrow();
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var reload = executor.submit(() -> {
                reloading.countDown();
                resolver.reloadCache(List.of(second), List.of());
            });
            assertTrue(reloading.await(5, TimeUnit.SECONDS));
            assertFalse(reload.isDone());
            assertEquals(first, resolver.resolveByToken(501).orElseThrow());
            release.countDown();
            assertEquals(first, validation.get(5, TimeUnit.SECONDS));
            reload.get(5, TimeUnit.SECONDS);
            assertEquals(second, resolver.resolveByToken(501).orElseThrow());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private static Instrument instrument(UUID version, String symbol) {
        return new Instrument(501, version, 55, symbol, "NIFTY", BigDecimal.ZERO,
                new BigDecimal("0.05"), 25, InstrumentType.CE, "NFO-OPT", "NFO", true);
    }
}
