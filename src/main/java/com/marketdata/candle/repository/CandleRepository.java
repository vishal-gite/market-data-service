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
}