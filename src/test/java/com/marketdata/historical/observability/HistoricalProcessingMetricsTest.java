package com.marketdata.historical.observability;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Batch 5.7: verifies {@link HistoricalProcessingMetrics} registers the expected meters and
 * records against them (using a real {@link SimpleMeterRegistry} rather than a mock, since the
 * thing under test is the registration/recording wiring itself).
 */
class HistoricalProcessingMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final HistoricalProcessingMetrics metrics = new HistoricalProcessingMetrics(registry);

    @Test
    void recordsExportCompletedMetrics() {
        metrics.recordExportCompleted(1_000_000L, 250);

        assertThat(registry.get("marketdata.historical.export.latency").timer().count()).isEqualTo(1);
        assertThat(registry.get("marketdata.historical.export.completed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("marketdata.historical.export.rows").summary().totalAmount()).isEqualTo(250.0);
    }

    @Test
    void recordsExportFailedMetrics() {
        metrics.recordExportFailed(2_000_000L);

        assertThat(registry.get("marketdata.historical.export.latency").timer().count()).isEqualTo(1);
        assertThat(registry.get("marketdata.historical.export.failed").counter().count()).isEqualTo(1.0);
    }

    @Test
    void recordsQueryCompletedAndFailedMetrics() {
        metrics.recordQueryCompleted(500_000L, 42);
        metrics.recordQueryFailed(600_000L);

        assertThat(registry.get("marketdata.historical.query.completed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("marketdata.historical.query.failed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("marketdata.historical.query.rows").summary().totalAmount()).isEqualTo(42.0);
    }

    @Test
    void recordsDerivationOutcomesSeparatelyPerOutcomeTag() {
        metrics.recordDerivationOutcome("FINISHED");
        metrics.recordDerivationOutcome("FINISHED");
        metrics.recordDerivationOutcome("FAILED");

        assertThat(registry.get("marketdata.historical.derivation.outcome").tag("outcome", "FINISHED")
                .counter().count()).isEqualTo(2.0);
        assertThat(registry.get("marketdata.historical.derivation.outcome").tag("outcome", "FAILED")
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    void recordsPublicationOutcomesSeparatelyPerTypeAndSuccess() {
        metrics.recordPublicationOutcome("research-dataset-revision", true);
        metrics.recordPublicationOutcome("research-dataset-revision", false);
        metrics.recordPublicationOutcome("research-dataset-revision", false);

        assertThat(registry.get("marketdata.historical.publication.outcome")
                .tag("type", "research-dataset-revision").tag("success", "true").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("marketdata.historical.publication.outcome")
                .tag("type", "research-dataset-revision").tag("success", "false").counter().count()).isEqualTo(2.0);
    }
}
