package com.marketdata.quality.validator;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.quality.model.QualityCheckResult;

public interface MarketDataQualityValidator {
    QualityCheckResult validate(NormalizedTick tick, String pipelineSource);
    QualityCheckResult validate(NormalizedTick tick, String pipelineSource, Instrument instrument);
}