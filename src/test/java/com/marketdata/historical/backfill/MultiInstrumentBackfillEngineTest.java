package com.marketdata.historical.backfill;

import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.HistoricalMarketDataProvider;
import com.marketdata.historical.controller.dto.DiscoverBackfillRequestDto;
import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.repository.InstrumentRepository;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class MultiInstrumentBackfillEngineTest {

    @Test
    void reportsUnmatchedInstrumentSelectionAsInvalidRequest() {
        InstrumentRepository repository = mock(InstrumentRepository.class);
        BackfillTaskCoordinator coordinator = mock(BackfillTaskCoordinator.class);
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        when(client.isEntitlementActive()).thenReturn(true);
        when(repository.findKnownIndices(anyCollection())).thenReturn(List.of());

        MultiInstrumentBackfillEngine engine = new MultiInstrumentBackfillEngine(
                repository, coordinator, client, HistoricalTestProperties.create()
        );
        DiscoverBackfillRequestDto request = new DiscoverBackfillRequestDto(
                List.of("NIFTY"), true, false, false, null, null,
                Instant.parse("2024-01-01T00:00:00Z"),
                Instant.parse("2024-01-02T00:00:00Z"),
                TimeFrame.ONE_MINUTE
        );

        assertThrows(InvalidHistoricalRequestException.class, () -> engine.submit(request));
    }

    @Test
    void discoversUnderlyingOptionsAndFuturesFromInstrumentMaster() {
        InstrumentRepository repository = mock(InstrumentRepository.class);
        BackfillTaskCoordinator coordinator = mock(BackfillTaskCoordinator.class);
        HistoricalMarketDataProvider client = mock(HistoricalMarketDataProvider.class);
        when(client.isEntitlementActive()).thenReturn(true);
        Instrument index = new Instrument(100L, UUID.randomUUID(), 1L, "NIFTY 50", "NIFTY 50",
                BigDecimal.ONE, BigDecimal.valueOf(0.05), 0, InstrumentType.INDEX, "INDICES", "NSE", true);
        DerivativeContract option = new DerivativeContract(200L, UUID.randomUUID(), "NIFTY",
                LocalDate.of(2024, 1, 25), BigDecimal.valueOf(22000), OptionType.CE,
                25, BigDecimal.valueOf(0.05), "OPTIONS", "NIFTY24JAN22000CE", "NFO");
        DerivativeContract future = new DerivativeContract(300L, UUID.randomUUID(), "NIFTY",
                LocalDate.of(2024, 1, 25), BigDecimal.ZERO, null,
                25, BigDecimal.valueOf(0.05), "FUTURES", "NIFTY24JANFUT", "NFO");
        when(repository.findKnownIndices(anyCollection())).thenReturn(List.of(index));
        when(repository.findKnownDerivatives(anyCollection(), eq(true), eq(true), isNull(), isNull()))
                .thenReturn(List.of(option, future));
        when(coordinator.submitJob(anyLong(), anyString(), any(), any(), any(), anyBoolean()))
                .thenReturn(UUID.randomUUID());

        MultiInstrumentBackfillEngine engine = new MultiInstrumentBackfillEngine(
                repository, coordinator, client, HistoricalTestProperties.create()
        );
        DiscoverBackfillRequestDto request = new DiscoverBackfillRequestDto(
                List.of("NIFTY"), true, true, true, null, null,
                Instant.parse("2024-01-01T00:00:00Z"),
                Instant.parse("2024-01-02T00:00:00Z"),
                TimeFrame.ONE_MINUTE
        );

        assertEquals(3, engine.submit(request).size());
        verify(coordinator).submitJob(100L, "NIFTY 50", request.fromTimestamp(), request.toTimestamp(),
                com.marketdata.historical.model.HistoricalInterval.MINUTE, false);
        verify(coordinator).submitJob(200L, "NIFTY24JAN22000CE", request.fromTimestamp(), request.toTimestamp(),
                com.marketdata.historical.model.HistoricalInterval.MINUTE, true);
        verify(coordinator).submitJob(300L, "NIFTY24JANFUT", request.fromTimestamp(), request.toTimestamp(),
                com.marketdata.historical.model.HistoricalInterval.MINUTE, true);
    }
}
