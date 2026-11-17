package com.marketdata.quality.rule;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.TickSanityState;

import java.util.Optional;

public interface QualityRule {
    String getName();
    int getOrder();
    Optional<QualityViolationRecord> evaluate(NormalizedTick currentTick, TickSanityState previousState);
}