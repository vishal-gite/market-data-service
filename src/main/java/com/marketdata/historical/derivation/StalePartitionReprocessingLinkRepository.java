package com.marketdata.historical.derivation;

import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence for {@code stale_partition_reprocessing_jobs} (migration
 * {@code V27__stale_partition_reprocessing_jobs.sql}): the reverse-lookup link from a
 * submitted {@code dataset_processing_jobs} row back to the stale-partition key + claimed
 * generation it was reprocessing, so {@link DerivationJobStatusPoller} can call {@code
 * StaleCandlePartitionService.reconcile}/{@code abandonReprocessing} on the correct partition
 * once the Flink job reaches a terminal state.
 */
public interface StalePartitionReprocessingLinkRepository {

    void insert(UUID processingJobId, long instrumentToken, LocalDate tradingDate, String timeframe,
            long claimedGeneration);

    Optional<StalePartitionReprocessingLink> findByProcessingJobId(UUID processingJobId);

    record StalePartitionReprocessingLink(
            UUID processingJobId,
            long instrumentToken,
            LocalDate tradingDate,
            String timeframe,
            long claimedGeneration
    ) {
    }
}
