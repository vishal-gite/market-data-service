package com.marketdata.historical.service;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.backfill.BackfillTaskCoordinator;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.controller.exception.HistoricalJobNotFoundException;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillChunkFailure;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import com.marketdata.instrument.repository.InstrumentRepository;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class HistoricalDataServiceImplTest {

    private final BackfillTaskCoordinator coordinator = mock(BackfillTaskCoordinator.class);
    private final HistoricalMarketDataProvider historicalClient = mock(HistoricalMarketDataProvider.class);
    private final HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
    private final InstrumentRepository instrumentRepository = mock(InstrumentRepository.class);
    private final ApplicationProperties properties = mock(ApplicationProperties.class);
    private final HistoricalDataServiceImpl service = new HistoricalDataServiceImpl(
            coordinator, historicalClient, repository, instrumentRepository, properties
    );

    @Test
    void cancelDelegatesToCoordinatorWhenJobExists() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job(jobId)));
        when(coordinator.cancelJob(jobId)).thenReturn(true);

        assertTrue(service.cancelBackfillJob(jobId));
        verify(coordinator).cancelJob(jobId);
    }

    @Test
    void cancelThrowsWhenJobUnknown() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.empty());

        assertThrows(HistoricalJobNotFoundException.class, () -> service.cancelBackfillJob(jobId));
        verify(coordinator, never()).cancelJob(any());
    }

    @Test
    void reconciliationSummarizesSucceededFailedAndPendingChunks() {
        UUID jobId = UUID.randomUUID();
        when(repository.findJobById(jobId)).thenReturn(Optional.of(job(jobId)));
        BackfillChunkFailure failure = new BackfillChunkFailure(
                jobId, 123L, Instant.EPOCH, Instant.EPOCH.plusSeconds(60), "boom", Instant.now()
        );
        when(repository.findFailedChunks(jobId)).thenReturn(List.of(failure));

        BackfillAuditRecord reconciliation = service.getReconciliation(jobId);

        assertEquals(jobId, reconciliation.jobId());
        assertEquals(10, reconciliation.totalChunksRequested());
        assertEquals(7, reconciliation.chunksSucceeded());
        assertEquals(1, reconciliation.chunksFailed());
        assertEquals(2, reconciliation.chunksPending());
        assertEquals(List.of(failure), reconciliation.rejectedChunks());
    }

    private BackfillJobProgress job(UUID jobId) {
        Instant now = Instant.now();
        return new BackfillJobProgress(
                jobId, 123L, "NIFTY", false, HistoricalInterval.MINUTE,
                now.minusSeconds(600), now, 10, 7, 700L,
                BackfillJobState.PARTIALLY_FAILED, "1 historical chunk(s) failed", now, now, "KITE"
        );
    }
}
