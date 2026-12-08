package com.marketdata.historical.rollingoption;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Mirrors {@code JdbcHistoricalArchiveOutboxRepository}'s claim/stale-lease-reclaim pattern
 * exactly (Task 2.3's concurrency-safe publication claim requirement), scoped to
 * {@code rolling_option_publication_outbox}.
 */
@Repository
public class JdbcRollingOptionOutboxRepository implements RollingOptionOutboxRepository {

    /** Same lease window as the exact-contract outbox -- a crashed/abandoned dispatcher worker's
     *  claim becomes reclaimable once stale, never leaving a row permanently stuck. */
    private static final String STALE_LEASE_INTERVAL = "2 minutes";

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final RowMapper<RollingOptionOutboxEntry> rowMapper;

    public JdbcRollingOptionOutboxRepository(NamedParameterJdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.rowMapper = (ResultSet rs, int rowNum) -> {
            try {
                RollingOptionArchiveEvent payload =
                        objectMapper.readValue(rs.getString("payload"), RollingOptionArchiveEvent.class);
                return new RollingOptionOutboxEntry(
                        UUID.fromString(rs.getString("logical_event_id")), payload, rs.getInt("attempt_count"));
            } catch (Exception e) {
                throw new SQLException("Failed to deserialize rolling_option_publication_outbox payload for "
                        + "logical_event_id=" + rs.getString("logical_event_id"), e);
            }
        };
    }

    @Override
    @Transactional
    public List<RollingOptionOutboxEntry> claimBatch(int limit) {
        String sql = """
            UPDATE rolling_option_publication_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE logical_event_id IN (
                SELECT logical_event_id FROM rolling_option_publication_outbox
                WHERE status = 'PENDING'
                   OR (status = 'DISPATCHING' AND last_attempt_at < now() - INTERVAL '%s')
                ORDER BY created_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING logical_event_id, payload, attempt_count
        """.formatted(STALE_LEASE_INTERVAL);
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("limit", limit), rowMapper);
    }

    @Override
    @Transactional
    public Optional<RollingOptionOutboxEntry> claimByLogicalEventId(UUID logicalEventId) {
        String sql = """
            UPDATE rolling_option_publication_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE logical_event_id = :id
              AND (status = 'PENDING' OR (status = 'DISPATCHING' AND last_attempt_at < now() - INTERVAL '%s'))
            RETURNING logical_event_id, payload, attempt_count
        """.formatted(STALE_LEASE_INTERVAL);
        List<RollingOptionOutboxEntry> result = jdbcTemplate.query(
                sql, new MapSqlParameterSource().addValue("id", logicalEventId), rowMapper);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    @Transactional
    public void markPublished(UUID logicalEventId) {
        String sql = """
            UPDATE rolling_option_publication_outbox
            SET status = 'PUBLISHED', published_at = now()
            WHERE logical_event_id = :id
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", logicalEventId));
    }

    @Override
    @Transactional
    public void markFailed(UUID logicalEventId, String error, int maxAttempts) {
        String truncatedError = error == null ? null : error.substring(0, Math.min(error.length(), 2000));
        String sql = """
            UPDATE rolling_option_publication_outbox
            SET attempt_count = attempt_count + 1,
                last_error = :error,
                status = CASE WHEN attempt_count + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END
            WHERE logical_event_id = :id
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", logicalEventId).addValue("error", truncatedError).addValue("maxAttempts", maxAttempts));
    }
}
