package com.marketdata.historical.controller.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.UUID;

/** Batch 5.6 export request body: scope + an optional caller-supplied idempotency key (if
 * omitted, one is deterministically derived from the scope so identical repeated requests
 * within the same revision/instrument/timeframe/range return the same job). */
public record CreateExportRequestDto(
        @NotNull UUID canonicalInstrumentId,
        @NotBlank String timeframe,
        @NotNull Instant from,
        @NotNull Instant to,
        String idempotencyKey
) {
}
