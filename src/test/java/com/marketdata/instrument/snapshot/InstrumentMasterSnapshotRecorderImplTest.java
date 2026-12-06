package com.marketdata.instrument.snapshot;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.ProviderName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Phase 4 Batch 4.1 unit tests for {@link InstrumentMasterSnapshotRecorderImpl}: verifies the
 * run lifecycle (start/append/complete/fail), batching, and -- critically -- that no method on
 * {@link InstrumentMasterSnapshotRecorder.SnapshotRecordingSession} ever throws back to the
 * caller even when the underlying repository fails, since snapshot archival must never corrupt
 * canonical-mapping registration.
 */
class InstrumentMasterSnapshotRecorderImplTest {

    private static final Clock FIXED_IST_CLOCK =
            Clock.fixed(Instant.parse("2025-06-10T03:00:00Z"), ZoneId.of("Asia/Kolkata"));

    private static CanonicalInstrumentAttributes attributes() {
        return new CanonicalInstrumentAttributes(
                InstrumentClass.EQUITY, "RELIANCE", null, null, null,
                "NSE", "NSE", 1, java.math.BigDecimal.valueOf(0.05), "RELIANCE", null, null);
    }

    @Test
    void startsRunAppendsEntriesAndCompletesAsCompletedWhenAllPersisted() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        UUID runId = UUID.randomUUID();
        when(repository.startRun(eq(ProviderName.KITE), any())).thenReturn(runId);
        // The recorder mutates (clears) its internal buffer immediately after the
        // appendEntries call for reuse, so a plain ArgumentCaptor would observe an
        // already-cleared list; capture the size at call time via the stubbed answer instead.
        java.util.concurrent.atomic.AtomicInteger observedBatchSize = new java.util.concurrent.atomic.AtomicInteger(-1);
        when(repository.appendEntries(eq(runId), eq(ProviderName.KITE), any(), any())).thenAnswer(invocation -> {
            List<?> entries = invocation.getArgument(3);
            observedBatchSize.set(entries.size());
            return entries.size();
        });

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.KITE);
        session.record("111", attributes());
        session.record("222", attributes());
        session.complete(2);

        verify(repository).startRun(ProviderName.KITE, LocalDate.of(2025, 6, 10));
        verify(repository).appendEntries(eq(runId), eq(ProviderName.KITE), eq(LocalDate.of(2025, 6, 10)), any());
        assertThat(observedBatchSize.get()).isEqualTo(2);
        verify(repository).completeRun(runId, 2, 2);
    }

    @Test
    void marksRunPartialWhenFewerEntriesPersistedThanParsed() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        UUID runId = UUID.randomUUID();
        when(repository.startRun(any(), any())).thenReturn(runId);
        when(repository.appendEntries(any(), any(), any(), any())).thenReturn(1);

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.DHAN);
        session.record("1", attributes());
        session.complete(2);

        verify(repository).completeRun(runId, 2, 1);
    }

    @Test
    void flushesInBatchesOfFiveHundred() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        UUID runId = UUID.randomUUID();
        when(repository.startRun(any(), any())).thenReturn(runId);
        when(repository.appendEntries(any(), any(), any(), any())).thenReturn(500);

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.ANGEL_ONE);
        for (int i = 0; i < 1200; i++) {
            session.record(String.valueOf(i), attributes());
        }
        session.complete(1200);

        // Two full 500-entry flushes mid-stream, plus a final flush of the remaining 200 on complete().
        verify(repository, times(3)).appendEntries(eq(runId), eq(ProviderName.ANGEL_ONE), any(), any());
    }

    @Test
    void failDoesNotThrowEvenWhenRepositoryFailRunThrows() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        UUID runId = UUID.randomUUID();
        when(repository.startRun(any(), any())).thenReturn(runId);
        org.mockito.Mockito.doThrow(new RuntimeException("db down")).when(repository).failRun(any(), any());

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.KITE);

        session.fail("parse error"); // must not throw
    }

    @Test
    void completeDoesNotThrowEvenWhenRepositoryAppendOrCompleteThrows() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        UUID runId = UUID.randomUUID();
        when(repository.startRun(any(), any())).thenReturn(runId);
        when(repository.appendEntries(any(), any(), any(), any())).thenThrow(new RuntimeException("insert failed"));

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.KITE);
        session.record("1", attributes());

        session.complete(1); // must not throw despite appendEntries throwing
    }

    @Test
    void recordDoesNotThrowAfterSessionAlreadyTerminal() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        when(repository.startRun(any(), any())).thenReturn(UUID.randomUUID());

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.KITE);
        session.complete(0);

        session.record("late-entry", attributes()); // after terminal: must not throw, must not be persisted
        verify(repository, never()).appendEntries(any(), any(), any(), any());
    }

    @Test
    void beginSnapshotFallsBackToNoOpWhenStartRunThrows() {
        InstrumentMasterSnapshotRepository repository = mock(InstrumentMasterSnapshotRepository.class);
        when(repository.startRun(any(), any())).thenThrow(new RuntimeException("db unavailable"));

        InstrumentMasterSnapshotRecorderImpl recorder = new InstrumentMasterSnapshotRecorderImpl(repository, FIXED_IST_CLOCK);
        InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session = recorder.beginSnapshot(ProviderName.KITE);

        // Must not throw, and must be a safe no-op from here on.
        session.record("1", attributes());
        session.complete(1);
        verify(repository, never()).appendEntries(any(), any(), any(), any());
        verify(repository, never()).completeRun(any(), anyInt(), anyInt());
    }
}
