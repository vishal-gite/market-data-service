package com.marketdata.calendar.service;

import com.marketdata.calendar.event.MarketStateEventPublisher;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.SpecialSessionType;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.provider.ExchangeHolidayProvider;
import com.marketdata.calendar.repository.TradingCalendarRepository;
import com.marketdata.calendar.resolver.DerivativeExpiryResolver;
import com.marketdata.calendar.resolver.MarketSessionResolver;
import com.marketdata.calendar.resolver.TradingDayCalculator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Task 2.9: {@link TradingCalendarServiceImpl#getSessionWindow} must build the window from the
 * actual special-session schedule (Muhurat/early-closure) rather than always returning standard
 * daytime hours -- this window is load-bearing for historical/live session-anchored candle
 * derivation (see DerivationSessionBoundaryResolver).
 */
class TradingCalendarServiceImplTest {

    private static final LocalDate SPECIAL_DATE = LocalDate.of(2026, 11, 8);

    private TradingCalendarRepository repository;
    private TradingDayCalculator tradingDayCalculator;
    private TradingCalendarServiceImpl service;

    @BeforeEach
    void setUp() {
        repository = mock(TradingCalendarRepository.class);
        tradingDayCalculator = mock(TradingDayCalculator.class);
        ExchangeHolidayProvider holidayProvider = mock(ExchangeHolidayProvider.class);
        DerivativeExpiryResolver expiryResolver = mock(DerivativeExpiryResolver.class);
        MarketSessionResolver sessionResolver = new MarketSessionResolver(tradingDayCalculator, repository);
        MarketStateEventPublisher eventPublisher = mock(MarketStateEventPublisher.class);
        Clock clock = Clock.fixed(Instant.parse("2026-11-08T05:00:00Z"), ZoneId.of("Asia/Kolkata"));

        service = new TradingCalendarServiceImpl(
                repository, holidayProvider, tradingDayCalculator, expiryResolver, sessionResolver, eventPublisher, clock
        );

        when(tradingDayCalculator.isTradingDay(SPECIAL_DATE, MarketSegment.NSE_EQUITY)).thenReturn(true);
        when(repository.findSpecialSession(any())).thenReturn(Optional.empty());
    }

    @Test
    void muhuratSessionUsesItsOwnIsolatedWindowNotStandardDaytimeHours() {
        SpecialTradingSession muhurat = new SpecialTradingSession(
                SPECIAL_DATE, LocalTime.of(18, 0), LocalTime.of(18, 15), LocalTime.of(19, 15),
                "Diwali Muhurat Trading", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.MUHURAT
        );
        when(repository.findSpecialSession(SPECIAL_DATE)).thenReturn(Optional.of(muhurat));

        TradingSessionWindow window = service.getSessionWindow(SPECIAL_DATE, MarketSegment.NSE_EQUITY);

        assertEquals(LocalTime.of(18, 0), window.preOpenStart());
        assertEquals(LocalTime.of(18, 15), window.tradingStart());
        assertEquals(LocalTime.of(19, 15), window.tradingEnd());
        assertTrue(window.isTradingDay());
    }

    @Test
    void earlyClosureSessionKeepsStandardMorningOpenButShortensTheClose() {
        SpecialTradingSession earlyClosure = new SpecialTradingSession(
                SPECIAL_DATE, null, LocalTime.of(9, 15), LocalTime.of(13, 0),
                "Shortened settlement-related session", Set.of(MarketSegment.NSE_EQUITY), SpecialSessionType.EARLY_CLOSURE
        );
        when(repository.findSpecialSession(SPECIAL_DATE)).thenReturn(Optional.of(earlyClosure));

        TradingSessionWindow window = service.getSessionWindow(SPECIAL_DATE, MarketSegment.NSE_EQUITY);

        // Standard morning open/pre-open preserved...
        assertEquals(LocalTime.of(9, 0), window.preOpenStart());
        assertEquals(LocalTime.of(9, 15), window.tradingStart());
        // ...but the close is the curated shortened time, not the standard 15:30.
        assertEquals(LocalTime.of(13, 0), window.tradingEnd());
    }

    @Test
    void nonTradingDayReturnsClosedWindowWithoutConsultingSpecialSessions() {
        when(tradingDayCalculator.isTradingDay(SPECIAL_DATE, MarketSegment.NSE_EQUITY)).thenReturn(false);

        TradingSessionWindow window = service.getSessionWindow(SPECIAL_DATE, MarketSegment.NSE_EQUITY);

        assertEquals(MarketSessionState.CLOSED, window.currentState());
        assertTrue(!window.isTradingDay());
    }

    @Test
    void regularDayWithNoSpecialSessionUsesStandardHours() {
        TradingSessionWindow window = service.getSessionWindow(SPECIAL_DATE, MarketSegment.NSE_EQUITY);

        assertEquals(LocalTime.of(9, 15), window.tradingStart());
        assertEquals(LocalTime.of(15, 30), window.tradingEnd());
    }
}
