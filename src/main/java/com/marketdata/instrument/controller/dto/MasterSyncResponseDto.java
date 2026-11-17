package com.marketdata.instrument.controller.dto;

import com.marketdata.instrument.model.MasterSyncStatus;

import java.time.Instant;
import java.util.UUID;

public record MasterSyncResponseDto(
        UUID versionId,
        long versionNumber,
        MasterSyncStatus status,
        int totalInstruments,
        int totalDerivatives,
        Instant activatedAt
) {}