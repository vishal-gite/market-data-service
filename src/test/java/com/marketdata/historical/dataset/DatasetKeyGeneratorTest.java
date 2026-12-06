package com.marketdata.historical.dataset;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Pure-logic unit tests for {@link DatasetKeyGenerator} — no database required. Verifies the
 * deterministic-identity contract from
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 1.
 */
class DatasetKeyGeneratorTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void sameLogicalScopeProducesTheSameKeyRegardlessOfMapAndListOrdering() {
        Map<String, Object> scopeA = new LinkedHashMap<>();
        scopeA.put("segment", "NSE_FO");
        scopeA.put("underlying", "NIFTY");

        Map<String, Object> scopeB = new LinkedHashMap<>();
        scopeB.put("underlying", "NIFTY");
        scopeB.put("segment", "NSE_FO");

        String keyA = DatasetKeyGenerator.generate(objectMapper, scopeA, List.of("1m", "5m"), "ZERODHA");
        String keyB = DatasetKeyGenerator.generate(objectMapper, scopeB, List.of("5m", "1m"), "ZERODHA");

        assertEquals(keyA, keyB);
    }

    @Test
    void differentInstrumentScopeProducesADifferentKey() {
        Map<String, Object> scope1 = Map.of("underlying", "NIFTY");
        Map<String, Object> scope2 = Map.of("underlying", "BANKNIFTY");

        String key1 = DatasetKeyGenerator.generate(objectMapper, scope1, List.of("1m"), "ZERODHA");
        String key2 = DatasetKeyGenerator.generate(objectMapper, scope2, List.of("1m"), "ZERODHA");

        assertNotEquals(key1, key2);
    }

    @Test
    void differentTimeframeSetProducesADifferentKey() {
        Map<String, Object> scope = Map.of("underlying", "NIFTY");

        String key1 = DatasetKeyGenerator.generate(objectMapper, scope, List.of("1m"), "ZERODHA");
        String key2 = DatasetKeyGenerator.generate(objectMapper, scope, List.of("1m", "5m"), "ZERODHA");

        assertNotEquals(key1, key2);
    }

    @Test
    void differentProviderScopeProducesADifferentKey() {
        Map<String, Object> scope = Map.of("underlying", "NIFTY");

        String key1 = DatasetKeyGenerator.generate(objectMapper, scope, List.of("1m"), "ZERODHA");
        String key2 = DatasetKeyGenerator.generate(objectMapper, scope, List.of("1m"), "OTHER_PROVIDER");

        assertNotEquals(key1, key2);
    }

    // --- H1: recursive canonicalization -----------------------------------------------------

    @Test
    void nestedMapKeyOrderingDoesNotAffectTheKeyAtAnyDepth() {
        Map<String, Object> inner1 = new LinkedHashMap<>();
        inner1.put("strike", 19500);
        inner1.put("expiry", "2024-01-25");

        Map<String, Object> scopeA = new LinkedHashMap<>();
        scopeA.put("underlying", "NIFTY");
        scopeA.put("option", inner1);

        Map<String, Object> inner2 = new LinkedHashMap<>();
        inner2.put("expiry", "2024-01-25");
        inner2.put("strike", 19500);

        Map<String, Object> scopeB = new LinkedHashMap<>();
        scopeB.put("option", inner2);
        scopeB.put("underlying", "NIFTY");

        String keyA = DatasetKeyGenerator.generate(objectMapper, scopeA, List.of("1m"), "ZERODHA");
        String keyB = DatasetKeyGenerator.generate(objectMapper, scopeB, List.of("1m"), "ZERODHA");

        assertEquals(keyA, keyB, "Map key order must never affect the key, at any nesting depth");
    }

    @Test
    void nestedListElementOrderIsSemanticallyMeaningfulAndProducesDifferentKeys() {
        Map<String, Object> scopeA = Map.of("underlyings", List.of("NIFTY", "BANKNIFTY"));
        Map<String, Object> scopeB = Map.of("underlyings", List.of("BANKNIFTY", "NIFTY"));

        String keyA = DatasetKeyGenerator.generate(objectMapper, scopeA, List.of("1m"), "ZERODHA");
        String keyB = DatasetKeyGenerator.generate(objectMapper, scopeB, List.of("1m"), "ZERODHA");

        assertNotEquals(keyA, keyB,
                "A nested list's element order is caller-meaningful and must not be reordered");
    }

    @Test
    void equivalentNumericRepresentationsOfTheSameValueProduceTheSameKey() {
        Map<String, Object> scopeInt = Map.of("underlying", "NIFTY", "strike", 19500);
        Map<String, Object> scopeLong = Map.of("underlying", "NIFTY", "strike", 19500L);
        Map<String, Object> scopeDouble = Map.of("underlying", "NIFTY", "strike", 19500.0d);

        String keyInt = DatasetKeyGenerator.generate(objectMapper, scopeInt, List.of("1m"), "ZERODHA");
        String keyLong = DatasetKeyGenerator.generate(objectMapper, scopeLong, List.of("1m"), "ZERODHA");
        String keyDouble = DatasetKeyGenerator.generate(objectMapper, scopeDouble, List.of("1m"), "ZERODHA");

        assertEquals(keyInt, keyLong, "Integer and Long representations of the same value must hash identically");
        assertEquals(keyInt, keyDouble, "Integer and Double representations of the same value must hash identically");
    }

    @Test
    void semanticallyDistinctNestedScopesProduceDifferentKeys() {
        Map<String, Object> scopeA = Map.of("underlying", "NIFTY",
                "option", Map.of("strike", 19500, "expiry", "2024-01-25"));
        Map<String, Object> scopeB = Map.of("underlying", "NIFTY",
                "option", Map.of("strike", 19600, "expiry", "2024-01-25"));

        String keyA = DatasetKeyGenerator.generate(objectMapper, scopeA, List.of("1m"), "ZERODHA");
        String keyB = DatasetKeyGenerator.generate(objectMapper, scopeB, List.of("1m"), "ZERODHA");

        assertNotEquals(keyA, keyB, "A different nested value must change the key even though top-level keys match");
    }
}
