package com.marketdata.recovery.reconciliation;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcReconciliationRepository implements ReconciliationRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcReconciliationRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<ReconciliationReport> ROW_MAPPER = (rs, rowNum) -> new ReconciliationReport(
            rs.getObject("report_id", UUID.class),
            rs.getLong("instrument_token"),
            rs.getDate("trading_date").toLocalDate(),
            rs.getInt("total_bars_evaluated"),
            rs.getInt("matched_bars"),
            rs.getInt("discrepancies_found"),
            rs.getInt("healed_bars"),
            rs.getInt("missing_bars_backfilled"),
            rs.getString("status"),
            Collections.emptyList(),
            rs.getTimestamp("executed_at").toInstant()
    );

    @Override
    @Transactional
    public void saveReport(ReconciliationReport r) {
        String sql = """
            INSERT INTO eod_reconciliation_reports (
                report_id, instrument_token, trading_date, total_bars_evaluated,
                matched_bars, discrepancies_found, healed_bars,
                missing_bars_backfilled, status, executed_at
            ) VALUES (
                :id, :token, :date, :total,
                :matched, :discrepancies, :healed,
                :backfilled, :status, :executedAt
            )
            ON CONFLICT (instrument_token, trading_date) DO UPDATE SET
                total_bars_evaluated = EXCLUDED.total_bars_evaluated,
                matched_bars = EXCLUDED.matched_bars,
                discrepancies_found = EXCLUDED.discrepancies_found,
                healed_bars = EXCLUDED.healed_bars,
                missing_bars_backfilled = EXCLUDED.missing_bars_backfilled,
                status = EXCLUDED.status,
                executed_at = EXCLUDED.executed_at
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", r.reportId())
                .addValue("token", r.instrumentToken())
                .addValue("date", Date.valueOf(r.tradingDate()))
                .addValue("total", r.totalBarsEvaluated())
                .addValue("matched", r.matchedBars())
                .addValue("discrepancies", r.discrepanciesFound())
                .addValue("healed", r.healedBars())
                .addValue("backfilled", r.missingBarsBackfilled())
                .addValue("status", r.status())
                .addValue("executedAt", Timestamp.from(r.executedAt()));

        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<ReconciliationReport> findByTokenAndDate(long instrumentToken, LocalDate tradingDate) {
        String sql = """
            SELECT * FROM eod_reconciliation_reports
            WHERE instrument_token = :token AND trading_date = :date
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("date", Date.valueOf(tradingDate));

        List<ReconciliationReport> list = jdbcTemplate.query(sql, params, ROW_MAPPER);
        return list.isEmpty() ? Optional.empty() : Optional.of(list.getFirst());
    }

    @Override
    public List<ReconciliationReport> findByTradingDate(LocalDate tradingDate) {
        String sql = "SELECT * FROM eod_reconciliation_reports WHERE trading_date = :date ORDER BY instrument_token ASC";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("date", Date.valueOf(tradingDate)), ROW_MAPPER);
    }
}