package com.marketdata.historical.observability;

import com.marketdata.historical.dataset.StaleCandlePartition;
import com.marketdata.historical.dataset.StaleCandlePartitionRepository;
import com.marketdata.historical.dataset.StalePartitionStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Batch 5.7: verifies {@link StalePartitionBacklogMetrics} registers gauges that sample the
 * repository live (on each read) rather than caching a stale count, by mutating the mock's
 * stub between two reads of the same gauge.
 */
class StalePartitionBacklogMetricsTest {

    private final StaleCandlePartitionRepository repository = mock(StaleCandlePartitionRepository.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    private StaleCandlePartition partition() {
        return new StaleCandlePartition(123L, LocalDate.of(2024, 1, 1), "1m",
                java.time.Instant.now(), java.time.Instant.now(), 1, StalePartitionStatus.PENDING_REPROCESS,
                1L, null, "evt-1", null, null);
    }

    @Test
    void gaugesReflectCurrentRepositoryStateOnEachSample() {
        when(repository.findByStatus(StalePartitionStatus.PENDING_REPROCESS)).thenReturn(List.of());
        when(repository.findByStatus(StalePartitionStatus.REPROCESSING)).thenReturn(List.of());
        new StalePartitionBacklogMetrics(registry, repository);

        assertThat(registry.get("marketdata.historical.stale_partition.backlog").gauge().value()).isEqualTo(0.0);
        assertThat(registry.get("marketdata.historical.stale_partition.in_flight").gauge().value()).isEqualTo(0.0);

        when(repository.findByStatus(StalePartitionStatus.PENDING_REPROCESS)).thenReturn(List.of(partition(), partition()));
        when(repository.findByStatus(StalePartitionStatus.REPROCESSING)).thenReturn(List.of(partition()));

        assertThat(registry.get("marketdata.historical.stale_partition.backlog").gauge().value()).isEqualTo(2.0);
        assertThat(registry.get("marketdata.historical.stale_partition.in_flight").gauge().value()).isEqualTo(1.0);
    }
}
