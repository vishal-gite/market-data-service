package com.marketdata.datalake.iceberg;

import org.apache.iceberg.data.Record;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Thrown by {@link IcebergRowDeltaWriter#replace} (rem-4.3) when two or more candidate
 * rows for the same equality key ({@code canonical_instrument_id}, {@code candle_interval},
 * {@code bucket_start_time}) tie at the highest {@code archive_sequence} but are not
 * value-identical.
 *
 * <p>This covers genuine conflicts that must never be silently resolved by guessing a
 * winner: a true concurrent-correction race (two corrections computed from different
 * inputs both claiming the same sequence number), and cross-provider disagreement (two
 * providers' candles both resolving to the same canonical instrument/bucket). The caller
 * (a correction/reconciliation job) must catch this, record/route the conflict for
 * explicit operator or policy resolution, and must not retry with the same inputs
 * expecting a different automatic outcome.</p>
 */
public final class AuthoritativeCandleAmbiguityException extends RuntimeException {

    private final String equalityKey;
    private final int tiedArchiveSequence;
    private final transient List<Record> conflictingCandidates;

    public AuthoritativeCandleAmbiguityException(String equalityKey, int tiedArchiveSequence,
            List<Record> conflictingCandidates) {
        super(buildMessage(equalityKey, tiedArchiveSequence, conflictingCandidates));
        this.equalityKey = equalityKey;
        this.tiedArchiveSequence = tiedArchiveSequence;
        this.conflictingCandidates = List.copyOf(conflictingCandidates);
    }

    private static String buildMessage(String equalityKey, int tiedArchiveSequence,
            List<Record> conflictingCandidates) {
        String providers = conflictingCandidates.stream()
                .map(r -> String.valueOf(r.getField("provider")))
                .collect(Collectors.joining(", "));
        String recordIds = conflictingCandidates.stream()
                .map(r -> String.valueOf(r.getField("record_id")))
                .collect(Collectors.joining(", "));
        return "Unresolved authoritative candle selection ambiguity for key=" + equalityKey
                + ": " + conflictingCandidates.size() + " candidates tie at archive_sequence="
                + tiedArchiveSequence + " but are not value-identical (providers=[" + providers
                + "], record_ids=[" + recordIds + "]). Refusing to silently pick a winner.";
    }

    public String equalityKey() {
        return equalityKey;
    }

    public int tiedArchiveSequence() {
        return tiedArchiveSequence;
    }

    public List<Record> conflictingCandidates() {
        return conflictingCandidates;
    }
}
