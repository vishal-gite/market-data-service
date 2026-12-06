package com.marketdata.candle.repository;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface CandleRepository {
    void upsert(CandleBar candle);
    void upsertBatch(Collection<CandleBar> candles);
    Optional<CandleBar> findByTokenAndBucket(long instrumentToken, Instant bucket, TimeFrame timeFrame);
    List<CandleBar> findHistoricalRange(long instrumentToken, Instant from, Instant to, TimeFrame timeFrame);
    void saveCorrection(CandleCorrectionRecord correctionRecord);

    /**
     * Applies a correction to an existing persisted candle, incrementing its
     * {@code correction_sequence} ordinal atomically in the same statement (Phase 5.2:
     * the minimum backward-compatible metadata needed for deterministic authoritative-row
     * selection downstream in the Iceberg archive -- see
     * {@code docs/service-1-phase5/PHASE_5_2_DATA_CONSISTENCY_CORRECTIONS.md} section 3).
     * Unlike {@link #upsert}/{@link #upsertBatch} (the normal live-build path, which never
     * touches this column), this method must only be called for a row that is already
     * known to exist (the caller -- {@code CandleCorrectionEngine} -- already verified this).
     *
     * @return the new {@code correction_sequence} value after the increment.
     * @throws IllegalStateException if no matching row exists to correct.
     */
    int applyCorrection(CandleBar correctedCandle);
}