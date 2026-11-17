package com.marketdata.candle.aggregator;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.common.models.NormalizedTick;

import java.time.Instant;
import java.util.List;

public interface CandleAggregator {
    void processTick(NormalizedTick tick);
    List<CandleBar> finalizeClosedBuckets(Instant watermarkThreshold, TimeFrame timeFrame);
}