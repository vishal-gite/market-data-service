package com.marketdata.historical.observability;

import com.marketdata.historical.dataset.StaleCandlePartitionRepository;
import com.marketdata.historical.dataset.StalePartitionStatus;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Batch 5.7 stale-partition backlog metric: a {@link Gauge} sampled on demand (not cached) from
 * {@code stale_candle_partitions}, so the reported backlog always reflects the current database
 * state rather than a stale in-memory counter that could drift from manual DB intervention or a
 * missed increment/decrement somewhere in the reprocessing lifecycle.
 */
@Component
public class StalePartitionBacklogMetrics {

    public StalePartitionBacklogMetrics(MeterRegistry registry, StaleCandlePartitionRepository repository) {
        Gauge.builder("marketdata.historical.stale_partition.backlog",
                        repository, r -> r.findByStatus(StalePartitionStatus.PENDING_REPROCESS).size())
                .description("Count of stale candle partitions currently awaiting reprocessing")
                .register(registry);
        Gauge.builder("marketdata.historical.stale_partition.in_flight",
                        repository, r -> r.findByStatus(StalePartitionStatus.REPROCESSING).size())
                .description("Count of stale candle partitions currently claimed for reprocessing")
                .register(registry);
    }
}
