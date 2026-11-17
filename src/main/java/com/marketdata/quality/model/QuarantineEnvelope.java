package com.marketdata.quality.model;

import com.marketdata.common.models.NormalizedTick;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record QuarantineEnvelope(
        UUID quarantineId,
        long instrumentToken,
        Instant quarantinedAt,
        NormalizedTick rejectedTick,
        List<QualityViolationRecord> violations,
        String pipelineSource
) {}