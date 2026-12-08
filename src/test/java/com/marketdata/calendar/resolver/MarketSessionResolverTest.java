package com.marketdata.calendar.resolver;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.SpecialSessionType;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Task 2.9/KI-17: a curated early-closure special session is still a standard (merely shortened)
 * regular trading day and must report {@link MarketSessionState#REGULAR_TRADING}, while a
 * genuinely non-standard special session (e.g. Muhurat) must still report
 * {@link MarketSessionState#SPECIAL_SESSION}.
 */
class MarketSessionResolverTest {

    private static final LocalDate DATE = LocalDate.of(2026, 11, 8);

    private TradingDayCalculator tradingDayCalculator;
    private TradingCalendarRepository repository;
    private MarketSessionResolver resolver;

    @BeforeEach
    void setUp() {
        tradingDayCalculator = mock(TradingDayCalculator.class);
        repository = mock(TradingCalendarRepository.class);
        resolver = new MarketSessionResolver(tradingDayCalculator, repository);
        when(tradingDayCalculator.isTradingDay(DATE, MarketSegment.NSE_EQUITY)).thenReturn(true);
    }

    @Test
    void earlyClosureSessionDuringItsActiveWindowReportsRegularTrading() {
        SpecialTradingSession earlyClosure = new SpecialTradingSession(
                DATE, null, LocalTime.of(9, 15), LocalTime.of(13, 0),
                "Shortened session", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.EARLY_CLOSURE
        );
        when(repository.findSpecialSession(DATE)).thenReturn(Optional.of(earlyClosure));
        ZonedDateTime duringSession = DATE.atTime(10, 0).atZone(MarketSessionResolver.IST_ZONE);

        MarketSessionState state = resolver.resolveCurrentState(duringSession, MarketSegment.NSE_EQUITY);

        assertEquals(MarketSessionState.REGULAR_TRADING, state);
    }

    @Test
    void muhuratSessionDuringItsActiveWindowReportsSpecialSession() {
        SpecialTradingSession muhurat = new SpecialTradingSession(
                DATE, LocalTime.of(18, 0), LocalTime.of(18, 15), LocalTime.of(19, 15),
                "Diwali Muhurat Trading", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.MUHURAT
        );
        when(repository.findSpecialSession(DATE)).thenReturn(Optional.of(muhurat));
        ZonedDateTime duringSession = DATE.atTime(18, 30).atZone(MarketSessionResolver.IST_ZONE);

        MarketSessionState state = resolver.resolveCurrentState(duringSession, MarketSegment.NSE_EQUITY);

        assertEquals(MarketSessionState.SPECIAL_SESSION, state);
    }

    @Test
    void earlyClosureSessionAfterShortenedCloseReportsClosedNotRegularTrading() {
        SpecialTradingSession earlyClosure = new SpecialTradingSession(
                DATE, null, LocalTime.of(9, 15), LocalTime.of(13, 0),
                "Shortened session", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.EARLY_CLOSURE
        );
        when(repository.findSpecialSession(DATE)).thenReturn(Optional.of(earlyClosure));
        ZonedDateTime afterClose = DATE.atTime(14, 0).atZone(MarketSessionResolver.IST_ZONE);

        MarketSessionState state = resolver.resolveCurrentState(afterClose, MarketSegment.NSE_EQUITY);

        assertEquals(MarketSessionState.CLOSED, state);
    }
}
