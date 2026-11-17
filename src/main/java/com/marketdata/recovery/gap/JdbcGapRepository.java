package com.marketdata.recovery.gap;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.util.List;
import java.util.UUID;

@Repository
public class JdbcGapRepository implements GapRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcGapRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<DataGapRecord> ROW_MAPPER = (rs, rowNum) -> new DataGapRecord(
            rs.getObject("gap_id", UUID.class),
            rs.getLong("instrument_token"),
            rs.getString("connection_id"),
            rs.getTimestamp("gap_start_time").toInstant(),
            rs.getTimestamp("gap_end_time").toInstant(),
            rs.getInt("recovered_candles_count"),
            RecoverySource.valueOf(rs.getString("recovery_source")),
            GapStatus.valueOf(rs.getString("status")),
            rs.getString("error_message"),
            rs.getTimestamp("detected_at").toInstant(),
            rs.getTimestamp("resolved_at") != null ? rs.getTimestamp("resolved_at").toInstant() : null
    );

    @Override
    @Transactional
    public void save(DataGapRecord r) {
        String sql = """
            INSERT INTO data_gap_records (
                gap_id, instrument_token, connection_id, gap_start_time, gap_end_time,
                recovered_candles_count, recovery_source, status, error_message,
                detected_at, resolved_at
            ) VALUES (
                :id, :token, :connId, :start, :end,
                :count, :source, :status, :err,
                :detectedAt, :resolvedAt
            )
            ON CONFLICT (gap_id) DO UPDATE SET
                recovered_candles_count = EXCLUDED.recovered_candles_count,
                recovery_source = EXCLUDED.recovery_source,
                status = EXCLUDED.status,
                error_message = EXCLUDED.error_message,
                resolved_at = EXCLUDED.resolved_at
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", r.gapId())
                .addValue("token", r.instrumentToken())
                .addValue("connId", r.connectionId())
                .addValue("start", Timestamp.from(r.gapStartTime()))
                .addValue("end", Timestamp.from(r.gapEndTime()))
                .addValue("count", r.recoveredCandlesCount())
                .addValue("source", r.recoverySource().name())
                .addValue("status", r.status().name())
                .addValue("err", r.errorMessage())
                .addValue("detectedAt", Timestamp.from(r.detectedAt()))
                .addValue("resolvedAt", r.resolvedAt() != null ? Timestamp.from(r.resolvedAt()) : null);

        jdbcTemplate.update(sql, params);
    }

    @Override
    public List<DataGapRecord> findRecentGaps(int limit) {
        String sql = "SELECT * FROM data_gap_records ORDER BY detected_at DESC LIMIT :limit";
        return jdbcTemplate.query(sql, new MapSqlParameterSource("limit", limit), ROW_MAPPER);
    }

    @Override
    public List<DataGapRecord> findUnresolvedGaps() {
        String sql = "SELECT * FROM data_gap_records WHERE status IN ('DETECTED', 'FAILED') ORDER BY detected_at ASC";
        return jdbcTemplate.query(sql, ROW_MAPPER);
    }
}