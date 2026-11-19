package com.marketdata.connectivity.provider;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class LiveProviderRegistryTest {

    @Test
    void emptyRegistryHasNoProviders() {
        LiveProviderRegistry registry = new LiveProviderRegistry(List.of());

        assertTrue(registry.all().isEmpty());
        assertTrue(registry.registeredIds().isEmpty());
        assertFalse(registry.isRegistered("kite"));
        assertTrue(registry.find("kite").isEmpty());
    }

    @Test
    void registersProvidersByTheirSelfReportedId() {
        LiveMarketDataProvider kite = stubProvider("kite");
        LiveMarketDataProvider dhan = stubProvider("dhan");

        LiveProviderRegistry registry = new LiveProviderRegistry(List.of(kite, dhan));

        assertEquals(2, registry.all().size());
        assertTrue(registry.isRegistered("kite"));
        assertTrue(registry.isRegistered("DHAN"), "lookup must be case-insensitive");
        assertSame(kite, registry.getOrThrow("kite"));
        assertSame(dhan, registry.getOrThrow("Dhan"));
        assertEquals(Set.of("kite", "dhan"), Set.copyOf(registry.registeredIds()));
    }

    @Test
    void rejectsDuplicateProviderIdsAtConstruction() {
        LiveMarketDataProvider first = stubProvider("kite");
        LiveMarketDataProvider second = stubProvider("KITE");

        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> new LiveProviderRegistry(List.of(first, second)));
        assertTrue(ex.getMessage().contains("kite"));
    }

    @Test
    void unknownProviderLookupThrowsDescriptiveException() {
        LiveProviderRegistry registry = new LiveProviderRegistry(List.of(stubProvider("kite")));

        NoSuchElementException ex = assertThrows(NoSuchElementException.class,
                () -> registry.getOrThrow("angel_one"));
        assertTrue(ex.getMessage().contains("angel_one"));
        assertTrue(ex.getMessage().contains("kite"));
    }

    @Test
    void blankProviderIdIsRejected() {
        LiveMarketDataProvider blank = stubProvider("   ");

        assertThrows(IllegalArgumentException.class, () -> new LiveProviderRegistry(List.of(blank)));
    }

    private static LiveMarketDataProvider stubProvider(String id) {
        return new LiveMarketDataProvider() {
            @Override
            public String providerId() {
                return id;
            }

            @Override
            public boolean isEnabled() {
                return true;
            }

            @Override
            public ProviderCapabilities capabilities() {
                return new ProviderCapabilities(id, true, false, false, Set.of(), 0, 0, 0, "stub");
            }

            @Override
            public boolean isConnected() {
                return true;
            }

            @Override
            public boolean isAuthenticated() {
                return true;
            }

            @Override
            public long millisSinceLastFrame() {
                return 0;
            }

            @Override
            public int maxRequestsPerSecond() {
                return 1;
            }

            @Override
            public int maxSubscribedInstrumentsPerConnection() {
                return 1;
            }

            @Override
            public int maxConcurrentConnections() {
                return 1;
            }
        };
    }
}
