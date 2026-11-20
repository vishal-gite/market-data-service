package com.marketdata.historical.backfill;

import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.model.BackfillJobProgress;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.model.HistoricalCandleRecord;
import com.marketdata.historical.model.HistoricalChunkWindow;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.HistoricalBackfillRepository;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class BackfillWorkerTest {

    @Test
    void retriesTransientFailuresAndPersistsSuccessfulChunk() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenThrow(new HistoricalClientException("temporary", null, true))
                .thenReturn(List.of(candle));

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1).run();

        verify(client, times(2)).fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false));
        verify(repository).batchUpsertHistoricalCandles(List.of(candle));
        verify(repository).recordChunkAudit(eq(chunk.chunkId()), eq(job.jobId()), eq(job.instrumentToken()),
                eq(chunk.fromTimestamp()), eq(chunk.toTimestamp()), eq(1), anyLong(), eq("SUCCESS"), isNull());
        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.COMPLETED, null);
    }

    @Test
    void resumesBySkippingPreviouslySuccessfulChunkAndContinuesAfterPartialFailure() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow completed = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalChunkWindow failed = chunk(1, "2024-01-01T09:16:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of(completed));
        when(client.fetchCandles(eq(job.instrumentToken()), eq(failed.fromTimestamp()), eq(failed.toTimestamp()),
                eq(job.interval()), eq(false), eq(false)))
                .thenThrow(new HistoricalClientException("invalid instrument token"));

        new BackfillWorker(job, List.of(completed, failed), client, repository, false, 0).run();

        verify(client, times(1)).fetchCandles(eq(job.instrumentToken()), eq(failed.fromTimestamp()), eq(failed.toTimestamp()),
                eq(job.interval()), eq(false), eq(false));
        verify(repository, never()).batchUpsertHistoricalCandles(anyCollection());
        verify(repository).recordChunkAudit(eq(failed.chunkId()), eq(job.jobId()), eq(job.instrumentToken()),
                eq(failed.fromTimestamp()), eq(failed.toTimestamp()), eq(0), anyLong(), eq("FAILED"), anyString());
        verify(repository, times(2)).reconcileJobProgress(
                eq(job.jobId()), eq(BackfillJobState.PARTIALLY_FAILED), anyString()
        );
    }

    @Test
    void stopsProcessingAndPersistsCancelledStateWhenCancellationIsRequested() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> true, null, null).run();

        verify(client, never()).fetchCandles(anyLong(), any(), any(), any(), anyBoolean(), anyBoolean());
        verify(repository).reconcileJobProgress(job.jobId(), BackfillJobState.CANCELLED, "Cancelled by operator");
    }

    @Test
    void publishesArchiveEventOnlyAfterSuccessfulPersistenceWithCorrectJobAndChunkIds() {
        // G2: verify BackfillWorker's actual wiring to HistoricalArchiveEventPublisher --
        // the archive publish must happen for each persisted candle, using this job's
        // and this chunk's own ids, and only after batchUpsertHistoricalCandles succeeds.
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.archive.HistoricalArchiveEventPublisher archivePublisher =
                mock(com.marketdata.historical.archive.HistoricalArchiveEventPublisher.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));

        InOrder inOrder = inOrder(repository, archivePublisher);

        new BackfillWorker(job, List.of(chunk), client, repository, false, 1, () -> false, null, archivePublisher).run();

        inOrder.verify(repository).batchUpsertHistoricalCandles(List.of(candle));
        inOrder.verify(archivePublisher).publishCandle(candle, job.jobId(), chunk.chunkId());
    }

    @Test
    void doesNotPublishArchiveEventWhenPersistenceFailsForChunk() {
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        HistoricalBackfillRepository repository = mock(HistoricalBackfillRepository.class);
        com.marketdata.historical.archive.HistoricalArchiveEventPublisher archivePublisher =
                mock(com.marketdata.historical.archive.HistoricalArchiveEventPublisher.class);
        BackfillJobProgress job = job();
        HistoricalChunkWindow chunk = chunk(0, "2024-01-01T09:15:00Z");
        HistoricalCandleRecord candle = candle(chunk.fromTimestamp());
        when(repository.findSuccessfulChunks(job.jobId())).thenReturn(List.of());
        when(client.fetchCandles(eq(job.instrumentToken()), any(), any(), eq(job.interval()), eq(false), eq(false)))
                .thenReturn(List.of(candle));
        doThrow(new org.springframework.dao.DataIntegrityViolationException("db error"))
                .when(repository).batchUpsertHistoricalCandles(anyList());

        new BackfillWorker(job, List.of(chunk), client, repository, false, 0, () -> false, null, archivePublisher).run();

        verify(archivePublisher, never()).publishCandle(any(), any(), any());
    }

    private BackfillJobProgress job() {
        Instant start = Instant.parse("2024-01-01T09:15:00Z");
        return new BackfillJobProgress(
                UUID.randomUUID(), 123L, "NIFTY", false, HistoricalInterval.MINUTE,
                start, start.plusSeconds(120), 2, 0, 0L,
                BackfillJobState.SUBMITTED, null, start, start
        );
    }

    private HistoricalChunkWindow chunk(int sequence, String start) {
        Instant from = Instant.parse(start);
        return new HistoricalChunkWindow(UUID.randomUUID(), sequence, from, from.plusSeconds(60));
    }

    private HistoricalCandleRecord candle(Instant start) {
        return new HistoricalCandleRecord(
                123L, start, start.plusSeconds(60), HistoricalInterval.MINUTE,
                BigDecimal.ONE, BigDecimal.valueOf(2), BigDecimal.ONE, BigDecimal.valueOf(2), 10L, null
        );
    }
}
