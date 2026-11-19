package com.marketdata.persistence.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.persistence.batch.TickBatchBuffer;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.recovery.checkpoint.CheckpointManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Failure-injection tests for G3: checkpoint advancement must never outrun durable tick persistence.
 * These simulate the "crash between commit and checkpoint" class of bug by asserting the checkpoint
 * manager is only notified once a batch is confirmed durable (DB insert success, or successful disk
 * spool for later replay) and never when both durability paths fail.
 */
class AsyncTimescaleBatchWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void advancesCheckpointOnlyAfterSuccessfulDatabaseBatchInsert() {
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        when(repository.batchInsertTicks(anyCollection())).thenReturn(1);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        AsyncTimescaleBatchWriter writer = newWriter(repository, checkpointManager);

        TickEntity tick = tick(501, Instant.parse("2026-11-16T10:00:00Z"));
        writer.bufferTickForPersistence(tick);
        writer.flushPendingBatches();
        writer.drainAllRemaining();

        verify(repository).batchInsertTicks(anyCollection());
        verify(checkpointManager).recordTicksProgress(List.of(tick));
    }

    @Test
    void advancesCheckpointWhenDbWriteFailsButDiskSpoolSucceeds() {
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        when(repository.batchInsertTicks(anyCollection())).thenThrow(new RuntimeException("simulated DB outage"));
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        AsyncTimescaleBatchWriter writer = newWriter(repository, checkpointManager);

        TickEntity tick = tick(502, Instant.parse("2026-11-16T10:00:01Z"));
        writer.bufferTickForPersistence(tick);
        writer.drainAllRemaining();

        // DB insert failed, but the tick was durably spooled to disk (replayed later by SpoolReplayEngine),
        // so it is safe for the checkpoint to advance past it.
        verify(checkpointManager).recordTicksProgress(List.of(tick));
    }

    @Test
    void doesNotAdvanceCheckpointWhenBothDbWriteAndDiskSpoolFail() throws Exception {
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        when(repository.batchInsertTicks(anyCollection())).thenThrow(new RuntimeException("simulated DB outage"));
        CheckpointManager checkpointManager = mock(CheckpointManager.class);

        // Force both spool directories to fail by pre-creating them as plain files, so
        // Files.createDirectories(...) throws and the batch cannot be durably spooled either.
        Path primarySpool = tempDir.resolve("primary-spool-as-file");
        Path emergencySpool = tempDir.resolve("emergency-spool-as-file");
        Files.createFile(primarySpool);
        Files.createFile(emergencySpool);

        AsyncTimescaleBatchWriter writer = new AsyncTimescaleBatchWriter(
                new TickBatchBuffer(10, 10),
                repository,
                mock(MarketDataMetricsFacade.class),
                checkpointManager,
                Runnable::run,
                new ObjectMapper().findAndRegisterModules(),
                primarySpool.toString(),
                emergencySpool.toString()
        );

        TickEntity tick = tick(503, Instant.parse("2026-11-16T10:00:02Z"));
        writer.bufferTickForPersistence(tick);

        assertThrows(IllegalStateException.class, writer::drainAllRemaining);

        // Equivalent of "crash between commit and checkpoint": neither the DB insert nor the disk
        // spool succeeded, so the checkpoint must NOT be told this tick is durable.
        verify(checkpointManager, never()).recordTicksProgress(anyCollection());
    }

    @Test
    void checkpointNeverSeesMoreTicksThanWereDurablyFlushed() {
        // Regression guard for the specific G3 failure mode: a batch partially succeeds across
        // multiple flush cycles, and the checkpoint callback count must track flushed batches only.
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        AtomicInteger insertCalls = new AtomicInteger();
        when(repository.batchInsertTicks(anyCollection())).thenAnswer(inv -> {
            insertCalls.incrementAndGet();
            return ((List<?>) inv.getArgument(0)).size();
        });
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        AsyncTimescaleBatchWriter writer = newWriter(repository, checkpointManager);

        TickEntity first = tick(504, Instant.parse("2026-11-16T10:00:03Z"));
        TickEntity second = tick(504, Instant.parse("2026-11-16T10:00:04Z"));
        writer.bufferTickForPersistence(first);
        writer.drainAllRemaining();
        writer.bufferTickForPersistence(second);
        writer.drainAllRemaining();

        assertEquals(2, insertCalls.get());
        verify(checkpointManager).recordTicksProgress(List.of(first));
        verify(checkpointManager).recordTicksProgress(List.of(second));
    }

    @Test
    void shutdownHookDrainsBufferedTicksBeforeExit() {
        // Phase 4: previously nothing called drainAllRemaining() on JVM shutdown, so a
        // buffered-but-not-yet-flushed tick would be silently lost on a clean stop. onShutdown()
        // (the @PreDestroy hook) must flush it.
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        when(repository.batchInsertTicks(anyCollection())).thenReturn(1);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        AsyncTimescaleBatchWriter writer = newWriter(repository, checkpointManager);

        TickEntity tick = tick(505, Instant.parse("2026-11-16T10:00:05Z"));
        writer.bufferTickForPersistence(tick);

        writer.onShutdown();

        verify(repository).batchInsertTicks(anyCollection());
        verify(checkpointManager).recordTicksProgress(List.of(tick));
    }

    @Test
    void shutdownHookNeverThrowsEvenWhenDrainFailsHard() throws Exception {
        // A shutdown hook that throws can abort the rest of the Spring shutdown sequence
        // (other @PreDestroy beans, connection pool close, etc.); onShutdown() must swallow
        // and log the FAIL-STOP IllegalStateException that drainAllRemaining() can raise.
        TimescaleTickRepository repository = mock(TimescaleTickRepository.class);
        when(repository.batchInsertTicks(anyCollection())).thenThrow(new RuntimeException("simulated DB outage"));
        CheckpointManager checkpointManager = mock(CheckpointManager.class);

        Path primarySpool = tempDir.resolve("shutdown-primary-as-file");
        Path emergencySpool = tempDir.resolve("shutdown-emergency-as-file");
        Files.createFile(primarySpool);
        Files.createFile(emergencySpool);

        AsyncTimescaleBatchWriter writer = new AsyncTimescaleBatchWriter(
                new TickBatchBuffer(10, 10),
                repository,
                mock(MarketDataMetricsFacade.class),
                checkpointManager,
                Runnable::run,
                new ObjectMapper().findAndRegisterModules(),
                primarySpool.toString(),
                emergencySpool.toString()
        );

        TickEntity tick = tick(506, Instant.parse("2026-11-16T10:00:06Z"));
        writer.bufferTickForPersistence(tick);

        // Must not propagate -- onShutdown() catches everything drainAllRemaining() can throw.
        writer.onShutdown();
    }

    private AsyncTimescaleBatchWriter newWriter(TimescaleTickRepository repository, CheckpointManager checkpointManager) {
        return new AsyncTimescaleBatchWriter(
                new TickBatchBuffer(100, 100),
                repository,
                mock(MarketDataMetricsFacade.class),
                checkpointManager,
                Runnable::run,
                new ObjectMapper().findAndRegisterModules(),
                tempDir.resolve("spool").toString(),
                tempDir.resolve("emergency").toString()
        );
    }

    private static TickEntity tick(long token, Instant timestamp) {
        return new TickEntity(
                timestamp, token, BigDecimal.valueOf(100), 1, 10L,
                BigDecimal.valueOf(100), null, null, null, null
        );
    }
}
