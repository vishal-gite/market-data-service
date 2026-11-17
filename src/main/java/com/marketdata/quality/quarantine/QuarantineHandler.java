package com.marketdata.quality.quarantine;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.quality.model.QualityViolationRecord;

import java.util.List;

public interface QuarantineHandler {
    void handleQuarantine(NormalizedTick tick, List<QualityViolationRecord> violations, String pipelineSource);
}