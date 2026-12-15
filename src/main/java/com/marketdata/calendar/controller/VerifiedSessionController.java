package com.marketdata.calendar.controller;

import com.marketdata.calendar.model.MarketSegment;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Explicit recorded calendar evidence. Legacy schedules remain available for operational planning. */
@RestController
@RequestMapping("/api/v1/calendar/evidence")
public class VerifiedSessionController {
    private static final ZoneId EXCHANGE_ZONE = ZoneId.of("Asia/Kolkata");
    private final JdbcTemplate jdbc;

    public VerifiedSessionController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public enum Type { REGULAR, SPECIAL, CLOSED }
    public record ImportDay(LocalDate date, Type type, Instant start, Instant end,
                            String sourceReference, Instant publishedAt, Instant expiringIndexContractsEnd) {
        public ImportDay(LocalDate date, Type type, Instant start, Instant end,
                         String sourceReference, Instant publishedAt) {
            this(date, type, start, end, sourceReference, publishedAt, null);
        }
    }
    public record Day(UUID evidenceId, LocalDate date, Type type, Instant start, Instant end,
                      String sourceReference, Instant publishedAt, Instant recordedAt, Instant expiringIndexContractsEnd) {}
    public record Window(String status, MarketSegment segment, LocalDate endDate, Instant knownBy,
                         List<Day> sessions, List<Day> coveredDays) {}

    @PostMapping("/{segment}")
    @Transactional
    public void record(@PathVariable MarketSegment segment, @RequestBody List<ImportDay> days) {
        if (days == null || days.isEmpty() || days.size() > 64) badRequest();
        var dates = new java.util.HashSet<LocalDate>();
        for (var day : days) {
            if (day == null || day.date() == null || day.type() == null || !dates.add(day.date())
                    || day.sourceReference() == null || day.sourceReference().isBlank() || day.sourceReference().length() > 512
                    || (day.expiringIndexContractsEnd() != null && (segment != MarketSegment.NSE_FNO
                        || day.type() == Type.CLOSED || day.start() == null || day.end() == null
                        || !day.start().isBefore(day.expiringIndexContractsEnd()) || day.expiringIndexContractsEnd().isAfter(day.end())))
                    || day.publishedAt() != null && day.publishedAt().isAfter(Instant.now())
                    || (day.type() == Type.CLOSED ? day.start() != null || day.end() != null
                        : day.start() == null || day.end() == null || !day.start().isBefore(day.end())
                            || !day.date().equals(day.start().atZone(EXCHANGE_ZONE).toLocalDate())
                            || !day.date().equals(day.end().minusNanos(1).atZone(EXCHANGE_ZONE).toLocalDate()))) badRequest();
            jdbc.update("""
                    INSERT INTO verified_trading_session_evidence (evidence_id, segment, session_date, session_type,
                        session_start, session_end, source_reference, published_at, expiring_index_contracts_end)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, UUID.randomUUID(), segment.name(), day.date(), day.type().name(),
                    sqlTime(day.start()), sqlTime(day.end()), day.sourceReference(), sqlTime(day.publishedAt()), sqlTime(day.expiringIndexContractsEnd()));
        }
    }

    @GetMapping("/{segment}/sessions")
    public Window resolve(@PathVariable MarketSegment segment, @RequestParam LocalDate endDate,
                          @RequestParam Instant knownBy, @RequestParam int count) {
        if (count < 1 || count > 32 || endDate == null || endDate.getYear() < 1900 || endDate.getYear() > 2200
                || knownBy == null || knownBy.isAfter(Instant.now())) badRequest();
        var indexed = new HashMap<LocalDate, Day>();
        jdbc.query("""
                SELECT DISTINCT ON (session_date) *
                FROM verified_trading_session_evidence
                WHERE segment = ? AND session_date BETWEEN ? AND ? AND recorded_at <= ?
                ORDER BY session_date, recorded_at DESC, evidence_id
                """, (org.springframework.jdbc.core.RowCallbackHandler) rs -> {
            LocalDate date = rs.getObject("session_date", LocalDate.class);
            indexed.put(date, new Day(rs.getObject("evidence_id", UUID.class), date,
                    Type.valueOf(rs.getString("session_type")), timestamp(rs, "session_start"),
                    timestamp(rs, "session_end"), rs.getString("source_reference"), timestamp(rs, "published_at"),
                    timestamp(rs, "recorded_at"), timestamp(rs, "expiring_index_contracts_end")));
        }, segment.name(), endDate.minusDays(63), endDate, sqlTime(knownBy));
        var sessions = new ArrayList<Day>();
        var covered = new ArrayList<Day>();
        for (int offset = 0; offset < 64 && sessions.size() < count; offset++) {
            var day = indexed.get(endDate.minusDays(offset));
            if (day == null) break;
            covered.addFirst(day);
            if (day.type() != Type.CLOSED) sessions.addFirst(day);
        }
        boolean complete = sessions.size() == count;
        return new Window(complete ? "COMPLETE" : "UNAVAILABLE", segment, endDate, knownBy,
                complete ? List.copyOf(sessions) : List.of(), List.copyOf(covered));
    }

    private static java.time.OffsetDateTime sqlTime(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }

    private static Instant timestamp(java.sql.ResultSet rs, String field) throws java.sql.SQLException {
        var value = rs.getTimestamp(field);
        return value == null ? null : value.toInstant();
    }

    private static void badRequest() {
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid bounded calendar evidence");
    }
}
