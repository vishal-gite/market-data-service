package com.marketdata.historical.coverage;

import com.marketdata.candle.model.TimeFrame;

/**
 * One (instrument, timeframe) pair identified in {@code historical_backfill_jobs} as a
 * gap-detection target. A single instrument may appear multiple times, once per distinct
 * timeframe it has actually been backfilled at (Batch 4.2: coverage is no longer assumed to be
 * 1-minute-only).
 */
public record BackfilledInstrument(long instrumentToken, String tradingSymbol, boolean isDerivative, TimeFrame timeframe) {}
