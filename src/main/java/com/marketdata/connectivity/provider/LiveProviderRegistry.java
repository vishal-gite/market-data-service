package com.marketdata.connectivity.provider;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;

/**
 * Dynamic, Spring-discovered registry of every {@link LiveMarketDataProvider} bean
 * present in the application context.
 *
 * <p>This registry replaces the previous fixed {@code MarketDataBroker} enum and static
 * {@code ProviderCapabilityRegistry} map. Adding a new provider requires only
 * registering a new {@link LiveMarketDataProvider} Spring bean with a unique
 * {@link LiveMarketDataProvider#providerId()} — no change to this class, or to any
 * core pipeline code, is required.</p>
 *
 * <p>Startup validation: a duplicate provider id (case-insensitive) fails application
 * startup immediately with a clear error, rather than silently shadowing one
 * provider with another.</p>
 */
@Component
public class LiveProviderRegistry {

    private static final Logger log = LoggerFactory.getLogger(LiveProviderRegistry.class);

    private final Map<String, LiveMarketDataProvider> providersById;

    public LiveProviderRegistry(List<LiveMarketDataProvider> providers) {
        Map<String, LiveMarketDataProvider> byId = new LinkedHashMap<>();
        for (LiveMarketDataProvider provider : providers) {
            String id = normalize(provider.providerId());
            if (byId.containsKey(id)) {
                throw new IllegalStateException(
                        "Duplicate live market-data provider id registered: '" + id + "'. "
                                + "Each LiveMarketDataProvider bean must report a unique providerId().");
            }
            byId.put(id, provider);
        }
        this.providersById = Map.copyOf(byId);
    }

    @PostConstruct
    void logRegisteredProviders() {
        if (providersById.isEmpty()) {
            log.warn("No LiveMarketDataProvider beans are registered. No live provider can be selected.");
            return;
        }
        providersById.forEach((id, provider) -> log.info(
                "Registered live market-data provider '{}' (enabled={})", id, provider.isEnabled()));
    }

    /** Looks up a provider by id, returning empty if no such provider is registered. */
    public Optional<LiveMarketDataProvider> find(String providerId) {
        if (providerId == null || providerId.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(providersById.get(normalize(providerId)));
    }

    /**
     * Looks up a provider by id, throwing a descriptive exception if unknown. Use this
     * at startup / configuration-selection points where an unknown provider must fail
     * fast rather than silently fall back to another provider.
     */
    public LiveMarketDataProvider getOrThrow(String providerId) {
        return find(providerId).orElseThrow(() -> new NoSuchElementException(
                "No live market-data provider registered with id '" + providerId + "'. "
                        + "Known providers: " + providersById.keySet()));
    }

    public boolean isRegistered(String providerId) {
        return find(providerId).isPresent();
    }

    public Collection<LiveMarketDataProvider> all() {
        return providersById.values();
    }

    public Collection<String> registeredIds() {
        return providersById.keySet();
    }

    private static String normalize(String providerId) {
        if (providerId == null || providerId.isBlank()) {
            throw new IllegalArgumentException("providerId() must not be null or blank");
        }
        return providerId.trim().toLowerCase(Locale.ROOT);
    }
}
