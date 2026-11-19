package com.marketdata.instrument.angelone;

import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.AngelOneInstrumentProvider;
import com.marketdata.instrument.provider.InstrumentProvider;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class AngelOneInstrumentMappingSyncServiceTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentProvider instrumentProvider = mock(InstrumentProvider.class);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    private static ByteArrayInputStream master(String... rows) {
        return new ByteArrayInputStream(AngelOneScripMasterParserTest.json(rows).getBytes(StandardCharsets.UTF_8));
    }

    private AngelOneInstrumentMappingSyncService service() {
        return new AngelOneInstrumentMappingSyncService(mappingService, AngelOneTestProperties.liveEnabled(), instrumentProvider);
    }

    @Test
    void registersEachParsedRowWithCompositeAngelOneTokenThroughCanonicalService() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        MappingRegistrationResult invalid = result(ValidationStatus.INVALID);
        when(mappingService.registerMapping(any())).thenReturn(valid, invalid);

        AngelOneInstrumentMappingSyncService.SyncSummary summary = service().syncFrom(master(
                AngelOneScripMasterParserTest.OPTION, AngelOneScripMasterParserTest.INDEX,
                AngelOneScripMasterParserTest.NCO_UNSUPPORTED));

        assertEquals(new AngelOneInstrumentMappingSyncService.SyncSummary(3, 1, 1, 0, 1, 0), summary);
        ArgumentCaptor<MappingRegistrationRequest> captor = ArgumentCaptor.forClass(MappingRegistrationRequest.class);
        verify(mappingService, times(2)).registerMapping(captor.capture());
        List<MappingRegistrationRequest> requests = captor.getAllValues();
        assertEquals(ProviderName.ANGEL_ONE, requests.getFirst().provider());
        assertEquals(MappingSource.INSTRUMENT_MASTER_SYNC, requests.getFirst().mappingSource());
        assertEquals(String.valueOf((2L << 32) | 35213L), requests.get(0).providerInstrumentId());
        assertEquals(String.valueOf((1L << 32) | 99926000L), requests.get(1).providerInstrumentId());
    }

    @Test
    void registrationFailuresAreCountedAndDoNotAbortSync() {
        when(mappingService.registerMapping(any())).thenThrow(new IllegalStateException("db down"));

        AngelOneInstrumentMappingSyncService.SyncSummary summary = service().syncFrom(master(
                AngelOneScripMasterParserTest.EQUITY, AngelOneScripMasterParserTest.FUTURE));

        assertEquals(2, summary.failed());
        assertEquals(0, summary.registered());
    }

    @Test
    void syncDownloadsFromInstrumentProvider() {
        when(instrumentProvider.downloadInstrumentsStream()).thenReturn(master(AngelOneScripMasterParserTest.EQUITY));
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);

        assertEquals(1, service().sync().registered());
    }

    @Test
    void startupSyncIsSkippedWhenLiveFeedDisabled() {
        AngelOneInstrumentMappingSyncService service = new AngelOneInstrumentMappingSyncService(
                mappingService, HistoricalTestProperties.create(), instrumentProvider);

        service.onApplicationReady();

        verifyNoInteractions(instrumentProvider, mappingService);
    }

    @Test
    void instrumentProviderDefaultsToPublicMasterUrl() {
        assertEquals(AngelOneInstrumentProvider.DEFAULT_INSTRUMENTS_URL,
                new AngelOneInstrumentProvider(" ", null).getSourceUrl());
        assertEquals("https://example.test/master.json",
                new AngelOneInstrumentProvider(" https://example.test/master.json ", null).getSourceUrl());
    }
}
