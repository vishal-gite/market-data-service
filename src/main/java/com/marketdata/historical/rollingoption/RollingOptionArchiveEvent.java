package com.marketdata.historical.rollingoption;

import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Durable Kafka archive event for a batch of rolling-option observations belonging to one
 * {@code (job, chunk)} execution (Batch 4 / Task 2.4).
 *
 * <p>{@code datasetCategory} is the explicit, machine-readable discriminator required by Task
 * 2.4's "Service 2 and Service 3 compatibility" section: downstream consumers must be able to
 * tell this apart from exact-contract candle archive events ({@code
 * HistoricalArchiveRecord.SOURCE_SYSTEM_*}) without inferring it from symbol names or topic
 * naming conventions alone.
 */
public record RollingOptionArchiveEvent(
        UUID logicalEventId,
        UUID rollingSeriesId,
        String datasetCategory,
        UUID sourceJobId,
        UUID sourceChunkId,
        int schemaVersion,
        List<RollingOptionObservation> observations,
        Instant publishedIntentAt
) {
    /**
     * Explicit category marker distinguishing an ATM-relative rolling-option series from
     * exact listed-contract candle history -- never to be confused or merged (Task 2.2/2.4).
     */
    public static final String DATASET_CATEGORY_ATM_RELATIVE_ROLLING_OPTION = "ATM_RELATIVE_ROLLING_OPTION";

    public RollingOptionArchiveEvent {
        if (datasetCategory == null || datasetCategory.isBlank()) {
            datasetCategory = DATASET_CATEGORY_ATM_RELATIVE_ROLLING_OPTION;
        }
        observations = List.copyOf(observations);
    }
}
