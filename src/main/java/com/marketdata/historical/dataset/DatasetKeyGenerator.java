package com.marketdata.historical.dataset;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Derives the deterministic {@code research_datasets.dataset_key} identity from
 * (instrumentScope, timeframeSet, providerScope), so the same logical scope always resolves to
 * the same row regardless of map ordering supplied by the caller, at any nesting depth. Pure
 * function, no I/O — see {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 1.
 *
 * <p><b>List ordering is treated as semantically meaningful and is never reordered.</b> A scope
 * value such as {@code ["NIFTY","BANKNIFTY"]} is not assumed equivalent to
 * {@code ["BANKNIFTY","NIFTY"]} — the caller may be expressing a priority/precedence order, or
 * ordering may simply be incidental; this generator cannot know which, so to avoid silently
 * conflating two scopes that the caller considers distinct, only {@code Map} keys (which have no
 * inherent order in JSON/semantics) are canonicalized by sorting. Elements nested inside a list
 * are still recursively canonicalized (so maps nested inside lists get consistent key ordering),
 * just not reordered relative to each other. The top-level {@code timeframeSet} list remains an
 * explicit, intentional exception: it is a flat set of timeframe codes with no meaningful order,
 * so it continues to be sorted as before.
 */
public final class DatasetKeyGenerator {

    private DatasetKeyGenerator() {
    }

    public static String generate(ObjectMapper objectMapper, Map<String, Object> instrumentScope,
            List<String> timeframeSet, String providerScope) {
        Object canonicalScope = canonicalize(instrumentScope);
        List<String> canonicalTimeframes = timeframeSet.stream().sorted().toList();
        String canonicalForm = writeCanonical(objectMapper, canonicalScope) + "|" + canonicalTimeframes + "|"
                + (providerScope == null ? "" : providerScope);
        return sha256Hex(canonicalForm);
    }

    /**
     * Recursively canonicalizes a parsed-JSON-shaped object graph (the only shapes
     * {@code instrumentScope} can legally contain, since it round-trips through JSONB):
     * {@link Map}, {@link List}, {@link String}, {@link Number}, {@link Boolean}, and
     * {@code null}. Maps are rebuilt into a key-sorted {@link TreeMap} with every value
     * recursively canonicalized; lists are rebuilt preserving element order with every element
     * recursively canonicalized; numbers are normalized through {@link BigDecimal} so that
     * equal numeric values of different Java types (e.g. {@code Integer 1} vs. {@code Long 1}
     * vs. {@code Double 1.0}) always serialize identically; everything else is returned as-is.
     */
    private static Object canonicalize(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> sorted = new TreeMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                sorted.put(String.valueOf(entry.getKey()), canonicalize(entry.getValue()));
            }
            return sorted;
        }
        if (value instanceof List<?> list) {
            List<Object> canonicalList = new ArrayList<>(list.size());
            for (Object element : list) {
                canonicalList.add(canonicalize(element));
            }
            return canonicalList;
        }
        if (value instanceof Object[] array) {
            List<Object> canonicalList = new ArrayList<>(array.length);
            for (Object element : array) {
                canonicalList.add(canonicalize(element));
            }
            return canonicalList;
        }
        if (value instanceof Number number) {
            // Strip trailing zeros so 1, 1L and 1.0 all normalize to the same literal, but keep
            // an unscaled plain-string form so large integers never render in scientific
            // notation (BigDecimal.toString() can do so for very large/small values).
            return new BigDecimal(number.toString()).stripTrailingZeros().toPlainString();
        }
        return value;
    }

    private static String writeCanonical(ObjectMapper objectMapper, Object canonicalScope) {
        try {
            return objectMapper.writeValueAsString(canonicalScope);
        } catch (Exception e) {
            throw new IllegalArgumentException("Could not serialize instrument scope for dataset key", e);
        }
    }

    private static String sha256Hex(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
