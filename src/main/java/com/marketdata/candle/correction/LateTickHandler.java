package com.marketdata.candle.correction;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.common.models.NormalizedTick;

import java.util.Optional;

public interface LateTickHandler {
    Optional<CandleBar> handleLateArrivingTick(NormalizedTick tick, CandleKey closedKey);
}