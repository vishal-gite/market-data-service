package com.marketdata.historical.backfill;

import com.marketdata.calendar.resolver.TradingDayCalculator;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.historical.chunk.HistoricalDateChunker;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.coverage.HistoricalCoverageGapDetectionService;
import com.marketdata.historical.manifest.DatasetManifestService;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.instrument.canonical.ProviderName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * R1.04 regression coverage: a historical backfill job's persisted provider must be enforced
 * at resume/recovery time, never silently recalculated from whichever historical-provider bean
 * happens to be active in current configuration.
 */
class BackfillTaskCoordinatorTest {

    private HistoricalMarketDataProvider activeProvider;
    private HistoricalBackfillRepository repository;

    private BackfillTaskCoordinator newCoordinator(ProviderName active) {
        activeProvider = mock(HistoricalMarketDataProvider.class);
        when(activeProvider.providerName()).thenReturn(active);

        HistoricalDateChunker chunker = mock(HistoricalDateChunker.class);
        when(chunker.partitionIntoChunks(any(), any(), any())).thenReturn(List.<HistoricalChunkWindow>of());
        repository = mock(HistoricalBackfillRepository.class);
        TradingDayCalculator tradingDayCalculator = mock(TradingDayCalculator.class);
        HistoricalArchiveEventPublisher archivePublisher = mock(HistoricalArchiveEventPublisher.class);
        HistoricalCoverageGapDetectionService coverageService = mock(HistoricalCoverageGapDetectionService.class);
        DatasetManifestService datasetManifestService = mock(DatasetManifestService.class);

        return new BackfillTaskCoordinator(
                chunker, activeProvider, repository, tradingDayCalculator, archivePublisher,
                coverageService, datasetManifestService, HistoricalTestProperties.create());
    }

    private BackfillJobProgress jobWithProvider(UUID jobId, String provider, BackfillJobState state) {
        Instant now = Instant.now();
        return new BackfillJobProgress(
                jobId, 256265L, "NIFTY 50", false, HistoricalInterval.MINUTE,
                now.minusSeconds(3600), now, 10, 5, 100L, state, null, now, now, provider);
    }

    private void awaitQuiescence(BackfillTaskCoordinator coordinator, UUID jobId) throws InterruptedException {
        for (int i = 0; i < 50 && coordinator.isRunning(jobId); i++) {
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    @Test
    void resumeJobRefusesToRunWhenPersistedProviderDiffersFromCurrentlyActiveProvider() {
        BackfillTaskCoordinator coordinator = newCoordinator(ProviderName.KITE);

        UUID jobId = UUID.randomUUID();
        BackfillJobProgress job = jobWithProvider(jobId, "DHAN", BackfillJobState.PARTIALLY_FAILED);
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job));

        boolean resumed = coordinator.resumeJob(jobId);

        assertThat(resumed).isFalse();
        assertThat(coordinator.isRunning(jobId)).isFalse();
        verify(activeProvider, never()).fetchCandles(anyLong(), any(), any(), any(), anyBoolean(), anyBoolean());
        verify(repository).updateJobProgress(eq(jobId), eq(0), eq(0L), eq(BackfillJobState.PARTIALLY_FAILED), anyString());
    }

    @Test
    void resumeJobProceedsWhenPersistedProviderMatchesActiveProvider() throws InterruptedException {
        BackfillTaskCoordinator coordinator = newCoordinator(ProviderName.KITE);

        UUID jobId = UUID.randomUUID();
        BackfillJobProgress job = jobWithProvider(jobId, "KITE", BackfillJobState.PARTIALLY_FAILED);
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job));

        boolean resumed = coordinator.resumeJob(jobId);

        assertThat(resumed).isTrue();
        awaitQuiescence(coordinator, jobId);
        verify(repository, never())
                .updateJobProgress(eq(jobId), anyInt(), anyLong(), eq(BackfillJobState.PARTIALLY_FAILED), anyString());
    }

    @Test
    void resumeJobProceedsWhenJobHasNoPersistedProviderForBackwardCompatibility() throws InterruptedException {
        BackfillTaskCoordinator coordinator = newCoordinator(ProviderName.KITE);

        UUID jobId = UUID.randomUUID();
        BackfillJobProgress job = jobWithProvider(jobId, null, BackfillJobState.PARTIALLY_FAILED);
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job));

        boolean resumed = coordinator.resumeJob(jobId);

        assertThat(resumed).isTrue();
        awaitQuiescence(coordinator, jobId);
    }

    @Test
    void resumeJobStillRefusesTerminalJobsRegardlessOfProvider() {
        BackfillTaskCoordinator coordinator = newCoordinator(ProviderName.KITE);

        UUID jobId = UUID.randomUUID();
        BackfillJobProgress completed = jobWithProvider(jobId, "DHAN", BackfillJobState.COMPLETED);
        when(repository.findJobById(jobId)).thenReturn(Optional.of(completed));

        boolean resumed = coordinator.resumeJob(jobId);

        assertThat(resumed).isFalse();
        // The terminal-state short circuit happens before the provider check; confirm no
        // provider-mismatch failure message was recorded for an already-terminal job.
        verify(repository, never()).updateJobProgress(eq(jobId), anyInt(), anyLong(), any(), anyString());
    }
}
