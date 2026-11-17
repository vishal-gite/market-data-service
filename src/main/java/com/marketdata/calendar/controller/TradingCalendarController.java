package com.marketdata.calendar.controller;

import com.marketdata.calendar.controller.dto.CurrentMarketStatusResponse;
import com.marketdata.calendar.controller.dto.ExpiryDateResolutionResponse;
import com.marketdata.calendar.controller.dto.TradingScheduleResponse;
import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.MarketSessionState;
import com.marketdata.calendar.model.TradingHoliday;
import com.marketdata.calendar.model.TradingSessionWindow;
import com.marketdata.calendar.service.TradingCalendarService;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.List;

@RestController
@RequestMapping("/api/v1/calendar")
public class TradingCalendarController {

    private final TradingCalendarService calendarService;

    public TradingCalendarController(TradingCalendarService calendarService) {
        this.calendarService = calendarService;
    }

    @GetMapping("/status/{segment}")
    public ResponseEntity<CurrentMarketStatusResponse> getMarketStatus(@PathVariable MarketSegment segment) {
        MarketSessionState state = calendarService.getCurrentSessionState(segment);
        return ResponseEntity.ok(new CurrentMarketStatusResponse(
                segment,
                state,
                state.isLiveFeedAllowed(),
                state.isOrderExecutionAllowed(),
                ZonedDateTime.now()
        ));
    }

    @GetMapping("/schedule/{segment}")
    public ResponseEntity<TradingScheduleResponse> getSchedule(
            @PathVariable MarketSegment segment,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date
    ) {
        LocalDate targetDate = (date != null) ? date : LocalDate.now();
        TradingSessionWindow window = calendarService.getSessionWindow(targetDate, segment);

        return ResponseEntity.ok(new TradingScheduleResponse(
                window.date(),
                window.segment(),
                window.currentState(),
                window.isTradingDay(),
                window.tradingStart(),
                window.tradingEnd()
        ));
    }

    @GetMapping("/expiry/resolve")
    public ResponseEntity<ExpiryDateResolutionResponse> resolveExpiry(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate theoreticalExpiry,
            @RequestParam MarketSegment segment
    ) {
        LocalDate resolved = calendarService.resolveExpiryDate(theoreticalExpiry, segment);
        boolean adjusted = !theoreticalExpiry.equals(resolved);

        return ResponseEntity.ok(new ExpiryDateResolutionResponse(
                segment,
                theoreticalExpiry,
                resolved,
                adjusted
        ));
    }

    @GetMapping("/holidays/{year}")
    public ResponseEntity<List<TradingHoliday>> getHolidays(@PathVariable int year) {
        return ResponseEntity.ok(calendarService.getHolidays(year));
    }

    @PostMapping("/sync/{year}")
    public ResponseEntity<Void> forceSyncHolidays(@PathVariable int year) {
        calendarService.syncAnnualHolidays(year);
        return ResponseEntity.accepted().build();
    }
}