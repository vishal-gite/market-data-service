package com.marketdata.historical.derivation;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.resolver.MarketSessionResolver;
import com.marketdata.calendar.service.TradingCalendarService;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DerivationSessionBoundaryResolverTest {

    private final TradingCalendarService tradingCalendarService = mock(TradingCalendarService.class);
    private final DerivationSessionBoundaryResolver resolver =
            new DerivationSessionBoundaryResolver(tradingCalendarService);

    @Test
    void resolvesUtcSessionBoundaryForATradingDay() {
        LocalDate date = LocalDate.of(2024, 6, 10);
        TradingSessionWindow window = new TradingSessionWindow(
                date, MarketSegment.NSE_EQUITY, MarketSessionState.CLOSED,
                LocalTime.of(9, 0), LocalTime.of(9, 15),
                LocalTime.of(9, 15), LocalTime.of(15, 30),
                LocalTime.of(16, 0), true
        );
        when(tradingCalendarService.getSessionWindow(date, MarketSegment.NSE_EQUITY)).thenReturn(window);

        Optional<DerivationSessionBoundaryResolver.SessionBoundary> boundary =
                resolver.resolve(date, MarketSegment.NSE_EQUITY);

        assertThat(boundary).isPresent();
        Instant expectedStart = ZonedDateTime.of(date, LocalTime.of(9, 15), MarketSessionResolver.IST_ZONE).toInstant();
        Instant expectedEnd = ZonedDateTime.of(date, LocalTime.of(15, 30), MarketSessionResolver.IST_ZONE).toInstant();
        assertThat(boundary.get().sessionStart()).isEqualTo(expectedStart);
        assertThat(boundary.get().sessionEnd()).isEqualTo(expectedEnd);
    }

    @Test
    void returnsEmptyForANonTradingDay() {
        LocalDate date = LocalDate.of(2024, 6, 9); // Sunday
        when(tradingCalendarService.getSessionWindow(any(), any()))
                .thenReturn(TradingSessionWindow.closed(date, MarketSegment.NSE_EQUITY));

        Optional<DerivationSessionBoundaryResolver.SessionBoundary> boundary =
                resolver.resolve(date, MarketSegment.NSE_EQUITY);

        assertThat(boundary).isEmpty();
    }
}
