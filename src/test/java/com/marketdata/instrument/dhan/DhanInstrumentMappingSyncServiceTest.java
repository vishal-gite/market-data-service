package com.marketdata.instrument.dhan;

import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.InstrumentProvider;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DhanInstrumentMappingSyncServiceTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentProvider instrumentProvider = mock(InstrumentProvider.class);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    @Test
    void registersEachParsedRowWithCompositeDhanTokenThroughCanonicalService() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        MappingRegistrationResult invalid = result(ValidationStatus.INVALID);
        when(mappingService.registerMapping(any())).thenReturn(valid, invalid);
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION,
                        DhanScripMasterParserTest.UNSUPPORTED_SEGMENT).getBytes(StandardCharsets.UTF_8)));

        assertEquals(new DhanInstrumentMappingSyncService.SyncSummary(3, 1, 1, 0, 1, 0), summary);
        ArgumentCaptor<MappingRegistrationRequest> captor = ArgumentCaptor.forClass(MappingRegistrationRequest.class);
        verify(mappingService, times(2)).registerMapping(captor.capture());
        List<MappingRegistrationRequest> requests = captor.getAllValues();
        assertEquals(ProviderName.DHAN, requests.getFirst().provider());
        assertEquals(MappingSource.INSTRUMENT_MASTER_SYNC, requests.getFirst().mappingSource());
        assertEquals(String.valueOf((1L << 32) | 100L), requests.get(0).providerInstrumentId());
        assertEquals(String.valueOf((2L << 32) | 35000L), requests.get(1).providerInstrumentId());
    }

    @Test
    void registrationFailuresAreCountedAndDoNotAbortSync() {
        when(mappingService.registerMapping(any())).thenThrow(new IllegalStateException("db down"));
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION)
                        .getBytes(StandardCharsets.UTF_8)));

        assertEquals(2, summary.failed());
        assertEquals(0, summary.registered());
    }

    @Test
    void syncDownloadsFromInstrumentProvider() {
        when(instrumentProvider.downloadInstrumentsStream()).thenReturn(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.INDEX).getBytes(StandardCharsets.UTF_8)));
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        assertEquals(1, service.sync().registered());
    }

    @Test
    void startupSyncIsSkippedWhenLiveFeedDisabled() {
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, com.marketdata.historical.HistoricalTestProperties.create(), instrumentProvider);

        service.onApplicationReady();

        verifyNoInteractions(instrumentProvider, mappingService);
    }
}
