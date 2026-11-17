package com.marketdata.quality.anomaly;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.TickSanityState;

import java.util.Optional;

public interface AnomalyDetector {
    Optional<QualityViolationRecord> detectSpike(NormalizedTick currentTick, TickSanityState previousState);
}