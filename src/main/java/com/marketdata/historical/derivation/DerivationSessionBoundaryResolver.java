package com.marketdata.historical.derivation;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.resolver.MarketSessionResolver;
import com.marketdata.calendar.service.TradingCalendarService;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.Optional;

/**
 * Resolves the UTC {@code sessionStart}/{@code sessionEnd} boundary for one trading date,
 * reusing the existing calendar infrastructure ({@link TradingCalendarService#getSessionWindow})
 * rather than duplicating holiday/special-session logic in flink-datalake (which is
 * deliberately calendar-agnostic -- see {@code DerivationTaskSpec} class javadoc in that
 * module). This is exactly the "Spring-side orchestration layer" referenced there.
 */
@Component
public class DerivationSessionBoundaryResolver {

    private final TradingCalendarService tradingCalendarService;

    public DerivationSessionBoundaryResolver(TradingCalendarService tradingCalendarService) {
        this.tradingCalendarService = tradingCalendarService;
    }

    /**
     * @return empty if {@code date} is not a trading day for {@code segment} (holiday/weekend) --
     *         callers must skip such dates rather than submit a task with a meaningless window.
     */
    public Optional<SessionBoundary> resolve(LocalDate date, MarketSegment segment) {
        TradingSessionWindow window = tradingCalendarService.getSessionWindow(date, segment);
        if (!window.isTradingDay()) {
            return Optional.empty();
        }
        Instant sessionStart = ZonedDateTime.of(date, window.tradingStart(), MarketSessionResolver.IST_ZONE).toInstant();
        Instant sessionEnd = ZonedDateTime.of(date, window.tradingEnd(), MarketSessionResolver.IST_ZONE).toInstant();
        return Optional.of(new SessionBoundary(sessionStart, sessionEnd));
    }

    public record SessionBoundary(Instant sessionStart, Instant sessionEnd) {
    }
}
