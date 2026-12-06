package com.marketdata.historical.controller.dto;

import com.marketdata.historical.dataset.ResearchDataset;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record ResearchDatasetResponseDto(
        UUID id,
        String datasetKey,
        Map<String, Object> instrumentScope,
        List<String> timeframeSet,
        String providerScope,
        Instant createdAt,
        int latestRevisionNumber
) {
    public static ResearchDatasetResponseDto from(ResearchDataset d) {
        return new ResearchDatasetResponseDto(
                d.id(), d.datasetKey(), d.instrumentScope(), d.timeframeSet(), d.providerScope(),
                d.createdAt(), d.latestRevisionNumber());
    }
}
