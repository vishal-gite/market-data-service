package com.marketdata.instrument.kite;

import com.marketdata.instrument.canonical.CanonicalInstrument;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.contractspec.ContractTradingStatus;
import com.marketdata.instrument.contractspec.InstrumentContractSpecHistoryRecorder;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.referencedata.indexcatalog.ReferenceIndexCatalogSeeder;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Batch 5 Tasks 2.6/2.8: verifies {@link KiteInstrumentMappingSyncService} hooks the new
 * contract-spec-history recorder and reference-index catalog seeder directly into
 * {@code registerOne}, firing only for VALID registrations, and that the index-catalog
 * seeder additionally fires only for {@link InstrumentClass#INDEX} attributes.
 */
class KiteInstrumentMappingSyncServiceReferenceDataHooksTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentContractSpecHistoryRecorder contractSpecRecorder = mock(InstrumentContractSpecHistoryRecorder.class);
    private final ReferenceIndexCatalogSeeder referenceIndexCatalogSeeder = mock(ReferenceIndexCatalogSeeder.class);

    private static MappingRegistrationResult validResult(UUID canonicalId) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(ValidationStatus.VALID);
        CanonicalInstrument canonicalInstrument = new CanonicalInstrument(
                canonicalId, InstrumentClass.EQUITY, "RELIANCE INDUSTRIES", null, null, null,
                "NSE", "NSE", 1, new BigDecimal("0.05"), "RELIANCE",
                com.marketdata.instrument.canonical.CanonicalInstrumentStatus.ACTIVE,
                null, null, Instant.now(), Instant.now());
        return new MappingRegistrationResult(mapping, canonicalInstrument, true, true, 1L);
    }

    private static MappingRegistrationResult invalidResult() {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(ValidationStatus.INVALID);
        return new MappingRegistrationResult(mapping, null, false, false, 1L);
    }

    private static Instrument equityInstrument(long token) {
        return new Instrument(token, UUID.randomUUID(), token, "RELIANCE", "RELIANCE INDUSTRIES",
                BigDecimal.valueOf(2500), new BigDecimal("0.05"), 1, InstrumentType.EQ, "NSE", "NSE", true);
    }

    private static Instrument indexInstrument(long token) {
        return new Instrument(token, UUID.randomUUID(), token, "INDIA VIX", "INDIA VIX",
                BigDecimal.ZERO, new BigDecimal("0.01"), 0, InstrumentType.INDEX, "INDICES", "NSE", true);
    }

    @Test
    void validEquityRegistrationRecordsContractSpecButDoesNotSeedReferenceIndex() {
        UUID canonicalId = UUID.randomUUID();
        MappingRegistrationResult valid = validResult(canonicalId);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(
                mappingService, com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder.INSTANCE,
                contractSpecRecorder, referenceIndexCatalogSeeder);

        service.syncFrom(List.of(equityInstrument(1L)), List.of());

        verify(contractSpecRecorder).recordObservation(
                eq(canonicalId), eq(ProviderName.KITE), anyString(),
                eq(1), eq(new BigDecimal("0.05")), eq(ContractTradingStatus.ACTIVE), eq("INR"),
                any(Instant.class), eq("KITE_INSTRUMENT_MASTER_SYNC"));
        verifyNoInteractions(referenceIndexCatalogSeeder);
    }

    @Test
    void validIndexRegistrationRecordsContractSpecAndSeedsReferenceIndex() {
        UUID canonicalId = UUID.randomUUID();
        MappingRegistrationResult valid = validResult(canonicalId);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(
                mappingService, com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder.INSTANCE,
                contractSpecRecorder, referenceIndexCatalogSeeder);

        service.syncFrom(List.of(indexInstrument(1L)), List.of());

        verify(contractSpecRecorder, times(1)).recordObservation(
                eq(canonicalId), eq(ProviderName.KITE), anyString(),
                any(), any(), eq(ContractTradingStatus.ACTIVE), eq("INR"), any(Instant.class), anyString());
        verify(referenceIndexCatalogSeeder).seedIfBenchmark(canonicalId, "INDIA VIX");
    }

    @Test
    void invalidRegistrationSkipsBothContractSpecAndReferenceIndexHooks() {
        MappingRegistrationResult invalid = invalidResult();
        when(mappingService.registerMapping(any())).thenReturn(invalid);
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(
                mappingService, com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder.INSTANCE,
                contractSpecRecorder, referenceIndexCatalogSeeder);

        KiteInstrumentMappingSyncService.SyncSummary summary =
                service.syncFrom(List.of(indexInstrument(1L)), List.of());

        assertEquals(0, summary.registered());
        assertEquals(1, summary.invalid());
        verify(contractSpecRecorder, never()).recordObservation(
                any(), any(), anyString(), any(), any(), any(), anyString(), any(), anyString());
        verifyNoInteractions(referenceIndexCatalogSeeder);
    }

    @Test
    void backwardCompatibleThreeArgConstructorDefaultsReferenceIndexSeederToNoOp() {
        UUID canonicalId = UUID.randomUUID();
        MappingRegistrationResult valid = validResult(canonicalId);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        // Pre-existing public 3-arg constructor: must still compile and work, with
        // reference-index seeding silently disabled (no-op).
        KiteInstrumentMappingSyncService service = new KiteInstrumentMappingSyncService(
                mappingService, com.marketdata.instrument.snapshot.NoOpInstrumentMasterSnapshotRecorder.INSTANCE,
                contractSpecRecorder);

        KiteInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(List.of(indexInstrument(1L)), List.of());

        assertEquals(1, summary.registered());
    }
}
