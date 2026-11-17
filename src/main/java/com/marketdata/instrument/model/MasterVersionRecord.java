package com.marketdata.instrument.model;

import java.time.Instant;
import java.util.UUID;

public record MasterVersionRecord(
        UUID versionId,
        long versionNumber,
        String sourceUrl,
        int totalRecords,
        int equityCount,
        int derivativeCount,
        String checksumSha256,
        MasterSyncStatus status,
        long downloadDurationMs,
        long parseDurationMs,
        Instant activatedAt,
        Instant createdAt
) {
    public static MasterVersionRecord createInitial(UUID versionId, String sourceUrl) {
        return new MasterVersionRecord(
                versionId,
                0L,
                sourceUrl,
                0,
                0,
                0,
                "",
                MasterSyncStatus.PENDING,
                0L,
                0L,
                null,
                Instant.now()
        );
    }
}