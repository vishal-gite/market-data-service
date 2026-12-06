package com.marketdata.instrument.kite;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Phase 4 Batch 4.1: verifies {@link KiteInstrumentMappingSyncService} drives provider
 * instrument-master snapshot recording alongside (and independent of) canonical-mapping
 * registration, via the new 2-arg constructor overload.
 */
class KiteInstrumentMappingSyncServiceSnapshotTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentMasterSnapshotRecorder snapshotRecorder = mock(InstrumentMasterSnapshotRecorder.class);
    private final InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session =
            mock(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession.class);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    private static Instrument equityInstrument(long token) {
        return new Instrument(token, UUID.randomUUID(), token, "RELIANCE", "RELIANCE INDUSTRIES",
                BigDecimal.valueOf(2500), new BigDecimal("0.05"), 1, InstrumentType.EQ, "NSE", "NSE", true);
    }

    @Test
    void recordsEveryParsedInstrumentAndCompletesSessionWithTotalParsedCount() {
        when(snapshotRecorder.beginSnapshot(ProviderName.KITE)).thenReturn(session);
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(mappingService, snapshotRecorder);

        service.syncFrom(List.of(equityInstrument(1L), equityInstrument(2L)), List.of());

        verify(snapshotRecorder).beginSnapshot(ProviderName.KITE);
        verify(session, times(2)).record(any(), any());
        verify(session).complete(2);
    }

    @Test
    void registrationProceedsUnaffectedWhenSnapshotSessionRecordThrows() {
        when(snapshotRecorder.beginSnapshot(ProviderName.KITE)).thenReturn(session);
        org.mockito.Mockito.doThrow(new RuntimeException("snapshot db down")).when(session).record(any(), any());
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(mappingService, snapshotRecorder);

        KiteInstrumentMappingSyncService.SyncSummary summary =
                service.syncFrom(List.of(equityInstrument(1L), equityInstrument(2L)), List.of());

        assertEquals(2, summary.registered());
        assertEquals(0, summary.failed());
    }

    @Test
    void backwardCompatibleOneArgConstructorStillDefaultsToNoOpRecording() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        // Pre-existing public 1-arg constructor: must still compile and work exactly as
        // before, with snapshot archival silently disabled.
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(mappingService);

        KiteInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(List.of(equityInstrument(1L)), List.of());

        assertEquals(1, summary.registered());
    }
}
