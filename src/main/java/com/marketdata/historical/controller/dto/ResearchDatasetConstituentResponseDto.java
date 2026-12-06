package com.marketdata.historical.controller.dto;

import com.marketdata.historical.dataset.ConstituentAvailabilityStatus;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;

import java.time.LocalDate;
import java.util.UUID;

public record ResearchDatasetConstituentResponseDto(
        long id,
        long instrumentToken,
        UUID canonicalInstrumentId,
        String timeframe,
        LocalDate tradingDate,
        ConstituentAvailabilityStatus availabilityStatus,
        UUID sourceJobId,
        int recordCount
) {
    public static ResearchDatasetConstituentResponseDto from(ResearchDatasetConstituent c) {
        return new ResearchDatasetConstituentResponseDto(
                c.id(), c.instrumentToken(), c.canonicalInstrumentId(), c.timeframe(), c.tradingDate(),
                c.availabilityStatus(), c.sourceJobId(), c.recordCount());
    }
}
