package com.marketdata.instrument.kite;

import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.service.InstrumentMasterSyncedEvent;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * R7 remediation tests: {@link KiteInstrumentMappingSyncService} is the previously-missing
 * Kite equivalent of {@code DhanInstrumentMappingSyncService}/{@code AngelOneInstrumentMappingSyncService}
 * (Pre-Phase-3 audit finding R7).
 */
class KiteInstrumentMappingSyncServiceTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(mappingService);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    private static Instrument indexInstrument(long token) {
        return new Instrument(token, UUID.randomUUID(), token, "NIFTY 50", "NIFTY 50",
                BigDecimal.valueOf(24500), new BigDecimal("0.05"), 0, InstrumentType.INDEX, "INDICES", "NSE", true);
    }

    private static Instrument equityInstrument(long token) {
        return new Instrument(token, UUID.randomUUID(), token, "RELIANCE", "RELIANCE INDUSTRIES",
                BigDecimal.valueOf(2500), new BigDecimal("0.05"), 1, InstrumentType.EQ, "NSE", "NSE", true);
    }

    private static DerivativeContract optionContract(long token) {
        return new DerivativeContract(token, UUID.randomUUID(), "NIFTY", LocalDate.of(2025, 12, 30),
                new BigDecimal("24000"), OptionType.CE, 50, new BigDecimal("0.05"), "OPTIONS",
                "NIFTY25DEC24000CE", "NFO");
    }

    private static DerivativeContract futureContract(long token) {
        return new DerivativeContract(token, UUID.randomUUID(), "NIFTY", LocalDate.of(2025, 12, 30),
                null, null, 50, new BigDecimal("0.05"), "FUTURES", "NIFTY25DECFUT", "NFO");
    }

    @Test
    void registersNonDerivativeInstrumentsWithKiteProviderAndMasterSyncSource() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);

        KiteInstrumentMappingSyncService.SyncSummary summary =
                service.syncFrom(List.of(indexInstrument(256265L), equityInstrument(738561L)), List.of());

        assertEquals(new KiteInstrumentMappingSyncService.SyncSummary(2, 0, 2, 0, 0), summary);
        ArgumentCaptor<MappingRegistrationRequest> captor = ArgumentCaptor.forClass(MappingRegistrationRequest.class);
        verify(mappingService, times(2)).registerMapping(captor.capture());
        for (MappingRegistrationRequest request : captor.getAllValues()) {
            assertEquals(ProviderName.KITE, request.provider());
            assertEquals(MappingSource.INSTRUMENT_MASTER_SYNC, request.mappingSource());
        }
        assertEquals("256265", captor.getAllValues().get(0).providerInstrumentId());
        assertEquals(InstrumentClass.INDEX, captor.getAllValues().get(0).attributes().instrumentClass());
        assertEquals("738561", captor.getAllValues().get(1).providerInstrumentId());
        assertEquals(InstrumentClass.EQUITY, captor.getAllValues().get(1).attributes().instrumentClass());
    }

    @Test
    void registersDerivativeContractsWithExpiryStrikeAndOptionTypePreserved() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);

        service.syncFrom(List.of(), List.of(optionContract(500001L), futureContract(500002L)));

        ArgumentCaptor<MappingRegistrationRequest> captor = ArgumentCaptor.forClass(MappingRegistrationRequest.class);
        verify(mappingService, times(2)).registerMapping(captor.capture());

        MappingRegistrationRequest optionRequest = captor.getAllValues().get(0);
        assertEquals("500001", optionRequest.providerInstrumentId());
        assertEquals(InstrumentClass.OPTION, optionRequest.attributes().instrumentClass());
        assertEquals(LocalDate.of(2025, 12, 30), optionRequest.attributes().expiryDate());
        assertEquals(0, optionRequest.attributes().strikePrice().compareTo(new BigDecimal("24000")));
        assertEquals(OptionType.CE, optionRequest.attributes().optionType());
        assertEquals("NFO-OPT", optionRequest.attributes().segment());

        MappingRegistrationRequest futureRequest = captor.getAllValues().get(1);
        assertEquals("500002", futureRequest.providerInstrumentId());
        assertEquals(InstrumentClass.FUTURE, futureRequest.attributes().instrumentClass());
        assertEquals("NFO-FUT", futureRequest.attributes().segment());
    }

    @Test
    void aTokenPresentInBothListsIsRegisteredExactlyOnceUsingDerivativeAttributes() {
        // Matches StreamingCsvInstrumentParser's actual behavior: every derivative row's
        // underlying Instrument row is also present in the instruments list.
        long token = 777L;
        Instrument asInstrument = new Instrument(token, UUID.randomUUID(), token, "NIFTY25DEC24000CE", "NIFTY",
                BigDecimal.ZERO, new BigDecimal("0.05"), 50, InstrumentType.CE, "NFO-OPT", "NFO", true);
        DerivativeContract asDerivative = optionContract(token);
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);

        KiteInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(List.of(asInstrument), List.of(asDerivative));

        verify(mappingService, times(1)).registerMapping(any());
        assertEquals(1, summary.registered());
        assertEquals(1, summary.instruments());
        assertEquals(1, summary.derivatives());
    }

    @Test
    void invalidRegistrationsAreCountedSeparatelyFromRegistered() {
        MappingRegistrationResult invalid = result(ValidationStatus.INVALID);
        when(mappingService.registerMapping(any())).thenReturn(invalid);

        KiteInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(List.of(indexInstrument(1L)), List.of());

        assertEquals(0, summary.registered());
        assertEquals(1, summary.invalid());
    }

    @Test
    void registrationFailuresAreCountedAndDoNotAbortTheRemainingSync() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any()))
                .thenThrow(new IllegalStateException("db down"))
                .thenReturn(valid);

        KiteInstrumentMappingSyncService.SyncSummary summary =
                service.syncFrom(List.of(indexInstrument(1L), equityInstrument(2L)), List.of());

        assertEquals(1, summary.failed());
        assertEquals(1, summary.registered());
    }

    @Test
    void eventListenerAsynchronouslyTriggersRegistrationForTheSyncedInstrumentSet() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);

        service.onInstrumentMasterSynced(new InstrumentMasterSyncedEvent(
                UUID.randomUUID(), List.of(indexInstrument(999L)), List.of()));

        verify(mappingService, timeout(5000).times(1)).registerMapping(any());
    }
}
