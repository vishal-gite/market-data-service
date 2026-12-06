package com.marketdata.instrument.angelone;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Phase 4 Batch 4.1: verifies {@link AngelOneInstrumentMappingSyncService} drives provider
 * instrument-master snapshot recording alongside (and independent of) canonical-mapping
 * registration, via the new 4-arg constructor overload.
 */
class AngelOneInstrumentMappingSyncServiceSnapshotTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentProvider instrumentProvider = mock(InstrumentProvider.class);
    private final InstrumentMasterSnapshotRecorder snapshotRecorder = mock(InstrumentMasterSnapshotRecorder.class);
    private final InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session =
            mock(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession.class);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    private static ByteArrayInputStream master(String... rows) {
        return new ByteArrayInputStream(AngelOneScripMasterParserTest.json(rows).getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void recordsEveryParsedRowAndCompletesSessionWithTotalParsedCount() {
        when(snapshotRecorder.beginSnapshot(ProviderName.ANGEL_ONE)).thenReturn(session);
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        AngelOneInstrumentMappingSyncService service = new AngelOneInstrumentMappingSyncService(
                mappingService, AngelOneTestProperties.liveEnabled(), instrumentProvider, snapshotRecorder);

        AngelOneInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(
                master(AngelOneScripMasterParserTest.OPTION, AngelOneScripMasterParserTest.INDEX));

        verify(snapshotRecorder).beginSnapshot(ProviderName.ANGEL_ONE);
        verify(session, times(2)).record(any(), any());
        verify(session).complete(2);
        assertEquals(2, summary.rows());
    }

    @Test
    void registrationProceedsUnaffectedWhenSnapshotSessionRecordThrows() {
        when(snapshotRecorder.beginSnapshot(ProviderName.ANGEL_ONE)).thenReturn(session);
        org.mockito.Mockito.doThrow(new RuntimeException("snapshot db down")).when(session).record(any(), any());
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        AngelOneInstrumentMappingSyncService service = new AngelOneInstrumentMappingSyncService(
                mappingService, AngelOneTestProperties.liveEnabled(), instrumentProvider, snapshotRecorder);

        AngelOneInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(
                master(AngelOneScripMasterParserTest.OPTION, AngelOneScripMasterParserTest.INDEX));

        assertEquals(2, summary.registered());
        assertEquals(0, summary.failed());
    }

    @Test
    void backwardCompatibleThreeArgConstructorStillDefaultsToNoOpRecording() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        // Package-private 3-arg constructor (pre-Phase-4): must still compile and work exactly
        // as before, with snapshot archival silently disabled.
        AngelOneInstrumentMappingSyncService service = new AngelOneInstrumentMappingSyncService(
                mappingService, AngelOneTestProperties.liveEnabled(), instrumentProvider);

        AngelOneInstrumentMappingSyncService.SyncSummary summary =
                service.syncFrom(master(AngelOneScripMasterParserTest.OPTION));

        assertEquals(1, summary.registered());
    }
}
