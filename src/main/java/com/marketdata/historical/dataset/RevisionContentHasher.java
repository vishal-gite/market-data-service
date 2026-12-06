package com.marketdata.historical.dataset;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.List;

/**
 * Computes the {@code research_dataset_revisions.output_content_hash} used by the
 * no-op-refresh rule: a regeneration whose deduplicated constituent content hashes identically
 * to the latest published revision (same coveredTo, same completeness status, same hash) must
 * not create a new revision row. See
 * {@code docs/service-1-phase5/DATASET_VERSIONING_AND_LINEAGE.md} sections 3-4.
 *
 * <p>Deliberately hashes a compact per-constituent summary (row counts, availability status,
 * date/instrument/timeframe identity) rather than full candle data, for practical hashing cost
 * — see the design rationale in that document.
 */
public final class RevisionContentHasher {

    private RevisionContentHasher() {
    }

    public static String hash(Instant coveredFrom, Instant coveredTo, RevisionCompletenessStatus completenessStatus,
            List<ConstituentContribution> dedupedConstituentsSortedDeterministically) {
        StringBuilder sb = new StringBuilder();
        sb.append(coveredFrom).append('|').append(coveredTo).append('|').append(completenessStatus).append('|');
        for (ConstituentContribution c : dedupedConstituentsSortedDeterministically) {
            sb.append(c.instrumentToken()).append(':')
                    .append(c.timeframe()).append(':')
                    .append(c.tradingDate()).append(':')
                    .append(c.availabilityStatus()).append(':')
                    .append(c.recordCount()).append(';');
        }
        return sha256Hex(sb.toString());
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
