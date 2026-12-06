package com.marketdata.candle.correction.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.candle.model.CandleCorrectionRecord;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcCandleCorrectionOutboxRepository implements CandleCorrectionOutboxRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final RowMapper<CandleCorrectionOutboxEntry> rowMapper;

    public JdbcCandleCorrectionOutboxRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.rowMapper = (ResultSet rs, int rowNum) -> {
            try {
                CandleCorrectionRecord payload = objectMapper.readValue(rs.getString("payload"), CandleCorrectionRecord.class);
                return new CandleCorrectionOutboxEntry(
                        UUID.fromString(rs.getString("correction_id")),
                        payload,
                        rs.getInt("attempt_count")
                );
            } catch (Exception e) {
                throw new SQLException("Failed to deserialize candle_correction_outbox payload for correction_id="
                        + rs.getString("correction_id"), e);
            }
        };
    }

    @Override
    @Transactional
    public void insertPending(CandleCorrectionRecord record) {
        String payloadJson;
        try {
            payloadJson = objectMapper.writeValueAsString(record);
        } catch (Exception e) {
            // A failure to serialize the record itself (not a publish/IO failure) means we
            // cannot durably record publish intent at all -- surfacing this prevents the
            // enclosing @Transactional method from silently committing a correction with no
            // recoverable publish trail.
            throw new IllegalStateException(
                    "Failed to serialize CandleCorrectionRecord " + record.correctionId() + " for outbox persistence", e);
        }

        String sql = """
            INSERT INTO candle_correction_outbox (
                correction_id, instrument_token, bucket_start_time, timeframe, payload, status
            ) VALUES (
                :correctionId, :token, :bucket, :tf, CAST(:payload AS jsonb), 'PENDING'
            )
            ON CONFLICT (correction_id) DO NOTHING
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("correctionId", record.correctionId())
                .addValue("token", record.instrumentToken())
                .addValue("bucket", Timestamp.from(record.bucketStartTime()))
                .addValue("tf", record.timeFrame().getCode())
                .addValue("payload", payloadJson);

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public List<CandleCorrectionOutboxEntry> claimBatch(int limit) {
        String sql = """
            UPDATE candle_correction_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE correction_id IN (
                SELECT correction_id FROM candle_correction_outbox
                WHERE status = 'PENDING'
                ORDER BY created_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING correction_id, payload, attempt_count
        """;
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("limit", limit);
        return jdbcTemplate.query(sql, params, rowMapper);
    }

    @Override
    @Transactional
    public Optional<CandleCorrectionOutboxEntry> claimById(UUID correctionId) {
        String sql = """
            UPDATE candle_correction_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE correction_id = :id AND status = 'PENDING'
            RETURNING correction_id, payload, attempt_count
        """;
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("id", correctionId);
        List<CandleCorrectionOutboxEntry> result = jdbcTemplate.query(sql, params, rowMapper);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    @Transactional
    public void markPublished(UUID correctionId) {
        String sql = """
            UPDATE candle_correction_outbox
            SET status = 'PUBLISHED', published_at = now()
            WHERE correction_id = :id
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", correctionId));
    }

    @Override
    @Transactional
    public void markFailed(UUID correctionId, String error, int maxAttempts) {
        String truncatedError = error == null ? null : error.substring(0, Math.min(error.length(), 2000));
        String sql = """
            UPDATE candle_correction_outbox
            SET attempt_count = attempt_count + 1,
                last_error = :error,
                status = CASE WHEN attempt_count + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END
            WHERE correction_id = :id
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", correctionId)
                .addValue("error", truncatedError)
                .addValue("maxAttempts", maxAttempts);
        jdbcTemplate.update(sql, params);
    }
}
