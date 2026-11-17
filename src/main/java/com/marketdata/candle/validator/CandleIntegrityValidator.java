package com.marketdata.candle.validator;

import com.marketdata.candle.model.CandleBar;

public interface CandleIntegrityValidator {
    boolean isValid(CandleBar candle);
    void validateOrThrow(CandleBar candle);
}