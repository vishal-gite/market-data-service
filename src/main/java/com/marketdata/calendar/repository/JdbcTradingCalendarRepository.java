package com.marketdata.calendar.repository;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.calendar.model.SpecialTradingSession;
import com.marketdata.calendar.model.TradingHoliday;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Array;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.*;
import java.util.stream.Collectors;

@Repository
public class JdbcTradingCalendarRepository implements TradingCalendarRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcTradingCalendarRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<TradingHoliday> HOLIDAY_ROW_MAPPER = new RowMapper<>() {
        @Override
        public TradingHoliday mapRow(ResultSet rs, int rowNum) throws SQLException {
            LocalDate date = rs.getDate("holiday_date").toLocalDate();
            String desc = rs.getString("description");
            boolean clearingOnly = rs.getBoolean("is_clearing_only");

            Array array = rs.getArray("affected_segments");
            Set<MarketSegment> segments = new HashSet<>();
            if (array != null) {
                String[] strSegments = (String[]) array.getArray();
                for (String s : strSegments) {
                    segments.add(MarketSegment.valueOf(s));
                }
            }

            return new TradingHoliday(date, desc, segments, clearingOnly);
        }
    };

    private static final RowMapper<SpecialTradingSession> SPECIAL_ROW_MAPPER = new RowMapper<>() {
        @Override
        public SpecialTradingSession mapRow(ResultSet rs, int rowNum) throws SQLException {
            LocalDate date = rs.getDate("session_date").toLocalDate();
            LocalTime preOpen = rs.getTime("pre_open_start").toLocalTime();
            LocalTime start = rs.getTime("trading_start").toLocalTime();
            LocalTime end = rs.getTime("trading_end").toLocalTime();
            String reason = rs.getString("reason");

            Array array = rs.getArray("affected_segments");
            Set<MarketSegment> segments = new HashSet<>();
            if (array != null) {
                String[] strSegments = (String[]) array.getArray();
                for (String s : strSegments) {
                    segments.add(MarketSegment.valueOf(s));
                }
            }

            return new SpecialTradingSession(date, preOpen, start, end, reason, segments);
        }
    };

    @Override
    @Transactional
    public void saveHolidays(Collection<TradingHoliday> holidays) {
        if (holidays == null || holidays.isEmpty()) return;

        String sql = """
            INSERT INTO exchange_holidays (holiday_date, description, affected_segments, is_clearing_only)
            VALUES (:date, :desc, :segments, :clearingOnly)
            ON CONFLICT (holiday_date) DO UPDATE SET
                description = EXCLUDED.description,
                affected_segments = EXCLUDED.affected_segments,
                is_clearing_only = EXCLUDED.is_clearing_only
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(holidays.size());
        for (TradingHoliday h : holidays) {
            String[] segStrings = h.affectedSegments().stream().map(Enum::name).toArray(String[]::new);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("date", Date.valueOf(h.holidayDate()))
                    .addValue("desc", h.description())
                    .addValue("segments", segStrings)
                    .addValue("clearingOnly", h.isClearingHolidayOnly());
            batch.add(params);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public List<TradingHoliday> getHolidaysForYear(int year) {
        String sql = """
            SELECT * FROM exchange_holidays
            WHERE EXTRACT(YEAR FROM holiday_date) = :year
            ORDER BY holiday_date ASC
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("year", year), HOLIDAY_ROW_MAPPER);
    }

    @Override
    public Optional<TradingHoliday> findHoliday(LocalDate date) {
        String sql = "SELECT * FROM exchange_holidays WHERE holiday_date = :date";
        List<TradingHoliday> res = jdbcTemplate.query(sql, new MapSqlParameterSource("date", Date.valueOf(date)), HOLIDAY_ROW_MAPPER);
        return res.isEmpty() ? Optional.empty() : Optional.of(res.getFirst());
    }

    @Override
    @Transactional
    public void saveSpecialSessions(Collection<SpecialTradingSession> sessions) {
        if (sessions == null || sessions.isEmpty()) return;

        String sql = """
            INSERT INTO special_trading_sessions (session_date, pre_open_start, trading_start, trading_end, reason, affected_segments)
            VALUES (:date, :preOpen, :start, :end, :reason, :segments)
            ON CONFLICT (session_date) DO UPDATE SET
                pre_open_start = EXCLUDED.pre_open_start,
                trading_start = EXCLUDED.trading_start,
                trading_end = EXCLUDED.trading_end,
                reason = EXCLUDED.reason,
                affected_segments = EXCLUDED.affected_segments
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(sessions.size());
        for (SpecialTradingSession s : sessions) {
            String[] segStrings = s.segments().stream().map(Enum::name).toArray(String[]::new);
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("date", Date.valueOf(s.sessionDate()))
                    .addValue("preOpen", java.sql.Time.valueOf(s.preOpenStart()))
                    .addValue("start", java.sql.Time.valueOf(s.regularTradingStart()))
                    .addValue("end", java.sql.Time.valueOf(s.regularTradingEnd()))
                    .addValue("reason", s.sessionReason())
                    .addValue("segments", segStrings);
            batch.add(params);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public Optional<SpecialTradingSession> findSpecialSession(LocalDate date) {
        String sql = "SELECT * FROM special_trading_sessions WHERE session_date = :date";
        List<SpecialTradingSession> res = jdbcTemplate.query(sql, new MapSqlParameterSource("date", Date.valueOf(date)), SPECIAL_ROW_MAPPER);
        return res.isEmpty() ? Optional.empty() : Optional.of(res.getFirst());
    }

    @Override
    public List<SpecialTradingSession> getSpecialSessionsForYear(int year) {
        String sql = """
            SELECT * FROM special_trading_sessions
            WHERE EXTRACT(YEAR FROM session_date) = :year
            ORDER BY session_date ASC
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("year", year), SPECIAL_ROW_MAPPER);
    }
}