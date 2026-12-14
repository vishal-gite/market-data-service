package com.marketdata.subscription.selection;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.subscription.model.SubscriptionTarget;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Reads the same immutable live manifest admitted by QFAE. Provider identity remains an MBDC lookup. */
@Component
public class RestrictedLiveUniverse {
    private static final Logger log = LoggerFactory.getLogger(RestrictedLiveUniverse.class);
    private static final int MAX_MANIFEST = 8 * 1024 * 1024;
    private final CanonicalInstrumentMappingService mappings;
    private final Map<Long, Permit> permits;
    private final String manifestSha256;

    private record Scope(Map<String, UUID> underlyings, Map<String, UUID> context, boolean futures) {}
    private record WireBinding(UUID canonicalId, UUID underlyingId, String provider, long providerToken,
                               String symbol, String product, LocalDate expiry, BigDecimal strike, String side) {}
    private record Permit(WireBinding binding, Instant effectiveFrom, Instant effectiveTo,
                          Instant knownAt, Instant expiresAt) {}

    public RestrictedLiveUniverse(SelectionProperties properties, ObjectMapper mapper,
            CanonicalInstrumentMappingService mappings,
            @Value("${marketdata.subscription.selection.universe.manifest:}") String manifest) throws IOException {
        this.mappings = mappings;
        if (!properties.getUniverse().isRestrictLive()) {
            permits = Map.of();
            manifestSha256 = null;
            return;
        }
        if (manifest.isBlank()) throw new IllegalArgumentException("Restricted live subscriptions require the QFAE manifest");
        byte[] bytes;
        try (var stream = Files.newInputStream(Path.of(manifest))) {
            bytes = stream.readNBytes(MAX_MANIFEST + 1);
        }
        if (bytes.length > MAX_MANIFEST) throw new IllegalArgumentException("Live manifest exceeds 8 MiB");
        var json = mapper.copy().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        var deployment = json.readTree(bytes);
        var scope = json.treeToValue(deployment.path("liveScope"), Scope.class);
        if (scope == null || scope.underlyings() == null || scope.context() == null) {
            throw new IllegalArgumentException("Restricted live manifest is missing scope");
        }
        var universe = properties.getUniverse();
        Set<String> configuredSpots = new HashSet<>();
        for (String underlying : universe.getUnderlyings()) configuredSpots.add(normalize(universe.spotSymbol(underlying)));
        var configuredBenchmarks = new HashSet<>(universe.effectiveBenchmarkSymbols());
        configuredBenchmarks.removeAll(configuredSpots);
        if (!configuredSpots.equals(scope.underlyings().keySet()) || !configuredBenchmarks.equals(scope.context().keySet())
                || scope.futures() != universe.isIncludeFutures()) {
            throw new IllegalArgumentException("Gateway universe differs from the pinned QFAE live scope");
        }
        var anchors = new HashMap<>(scope.underlyings());
        anchors.putAll(scope.context());
        var spotIds = Set.copyOf(scope.underlyings().values());
        var indexed = new HashMap<Long, Permit>();
        var seenAnchors = new HashSet<UUID>();
        var futureUnderlyings = new HashSet<UUID>();
        var optionUnderlyings = new HashSet<UUID>();
        var rows = deployment.path("references").path("entries");
        if (!rows.isArray() || rows.isEmpty() || rows.size() > 10_000) {
            throw new IllegalArgumentException("Restricted live manifest requires a bounded instrument catalog");
        }
        for (var row : rows) {
            var entry = json.treeToValue(row, Permit.class);
            var binding = entry.binding();
            if (!ProviderName.KITE.name().equalsIgnoreCase(binding.provider())) continue;
            if (entry.effectiveFrom() == null || entry.knownAt() == null || binding.providerToken() <= 0
                    || binding.canonicalId() == null || binding.underlyingId() == null || binding.product() == null
                    || entry.effectiveTo() != null && !entry.effectiveTo().isAfter(entry.effectiveFrom())) {
                throw new IllegalArgumentException("Invalid provider evidence in the live manifest");
            }
            if ("SPOT".equals(binding.product())) {
                if (!binding.canonicalId().equals(binding.underlyingId())
                        || !binding.canonicalId().equals(anchors.get(normalize(binding.symbol())))) {
                    throw new IllegalArgumentException("Unconfigured spot in the restricted live manifest");
                }
                seenAnchors.add(binding.canonicalId());
            } else if (!spotIds.contains(binding.underlyingId()) || entry.expiresAt() == null
                    || !("OPTION".equals(binding.product()) || scope.futures() && "FUTURE".equals(binding.product()))) {
                throw new IllegalArgumentException("Unconfigured derivative or missing exact expiry in the live manifest");
            }
            if (!"SPOT".equals(binding.product())) {
                if (!entry.expiresAt().atZone(IST_ZONE_ID).toLocalDate().equals(binding.expiry())) {
                    throw new IllegalArgumentException("Pinned expiry disagrees with the provider contract date");
                }
                if ("FUTURE".equals(binding.product())) futureUnderlyings.add(binding.underlyingId());
                else optionUnderlyings.add(binding.underlyingId());
            }
            if (indexed.putIfAbsent(binding.providerToken(), entry) != null) {
                throw new IllegalArgumentException("Multiple live bindings for a provider token require separate manifest epochs");
            }
        }
        if (!seenAnchors.equals(Set.copyOf(anchors.values())) || !optionUnderlyings.equals(spotIds)
                || !futureUnderlyings.equals(scope.futures() ? spotIds : Set.of())) {
            throw new IllegalArgumentException("Gateway provider bindings are incomplete for the configured live universe");
        }
        permits = Map.copyOf(indexed);
        try {
            manifestSha256 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    public boolean enabled() { return manifestSha256 != null; }

    public String manifestSha256() { return manifestSha256; }

    List<DerivativeContract> withoutExpiredContracts(List<DerivativeContract> contracts, Instant at) {
        if (!enabled()) return contracts;
        var elapsed = new HashSet<LocalDate>();
        var remaining = new HashSet<LocalDate>();
        var expiredTokens = new HashSet<Long>();
        // An unpinned strike must not keep an otherwise fully expired cohort in the nearest-expiry slot.
        for (var contract : contracts) {
            var permit = permits.get(contract.instrumentToken());
            if (permit == null || permit.expiresAt() == null
                    || !contract.expiryDate().equals(permit.expiresAt().atZone(IST_ZONE_ID).toLocalDate())) continue;
            if (at.isBefore(permit.expiresAt())) {
                remaining.add(contract.expiryDate());
            } else {
                elapsed.add(contract.expiryDate());
                expiredTokens.add(contract.instrumentToken());
            }
        }
        elapsed.removeAll(remaining);
        return contracts.stream().filter(contract -> !expiredTokens.contains(contract.instrumentToken())
                && !elapsed.contains(contract.expiryDate())).toList();
    }

    Set<SubscriptionTarget> authorized(Iterable<SubscriptionTarget> selection, Instant at) {
        var authorized = new LinkedHashSet<SubscriptionTarget>();
        int rejected = 0;
        for (var target : selection) {
            if (!enabled() || permits(target, at)) authorized.add(target);
            else rejected++;
        }
        if (rejected > 0) {
            log.warn("Withheld {} live subscription targets outside current canonical manifest evidence", rejected);
        }
        return authorized;
    }

    private boolean permits(SubscriptionTarget target, Instant at) {
        var permit = permits.get(target.instrumentToken());
        if (permit == null || at.isBefore(permit.effectiveFrom()) || at.isBefore(permit.knownAt())
                || permit.effectiveTo() != null && !at.isBefore(permit.effectiveTo())) return false;
        var binding = permit.binding();
        if (!normalize(target.tradingSymbol()).equals(normalize(binding.symbol()))) return false;
        if ("SPOT".equals(binding.product())) {
            if (!"INDEX".equals(target.instrumentType())) return false;
        } else {
            boolean kindMatches = switch (binding.product()) {
                case "FUTURE" -> "FUT".equals(target.instrumentType());
                case "OPTION" -> target.strike() != null && binding.strike() != null
                        && target.strike().compareTo(binding.strike()) == 0
                        && target.instrumentType() != null && target.instrumentType().equals(binding.side());
                default -> false;
            };
            if (!kindMatches || !at.isBefore(permit.expiresAt())
                    || !permit.expiresAt().atZone(IST_ZONE_ID).toLocalDate().equals(target.expiry())) return false;
        }
        return mappings.resolveCanonicalId(ProviderName.KITE, Long.toString(target.instrumentToken()), at)
                .filter(binding.canonicalId()::equals).isPresent();
    }

    private static String normalize(String symbol) {
        return symbol.trim().toUpperCase(Locale.ROOT);
    }
}
