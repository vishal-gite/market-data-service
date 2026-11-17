package com.marketdata.persistence.entity;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record ArchiveManifestEntity(
        UUID manifestId,
        LocalDate tradingDate,
        String targetTable,
        String storageUri,
        long recordCount,
        long compressedSizeBytes,
        String checksumSha256,
        ArchiveStatus status,
        String errorMessage,
        Instant startedAt,
        Instant completedAt
) {}