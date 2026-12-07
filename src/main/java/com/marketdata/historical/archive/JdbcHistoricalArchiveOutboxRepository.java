package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.historical.repository.ArchivePublicationCounts;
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
public class JdbcHistoricalArchiveOutboxRepository implements HistoricalArchiveOutboxRepository {

    /**
     * R1.13: same stale-claim-reclaim lease as {@code JdbcCandleCorrectionOutboxRepository} --
     * a row left in {@code DISPATCHING} by a crashed/abandoned worker becomes claimable again
     * once {@code last_attempt_at} (set at claim time) is older than this lease.
     */
    private static final String STALE_LEASE_INTERVAL = "2 minutes";

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final RowMapper<HistoricalArchiveOutboxEntry> rowMapper;

    public JdbcHistoricalArchiveOutboxRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.rowMapper = (ResultSet rs, int rowNum) -> {
            try {
                HistoricalArchiveRecord payload = objectMapper.readValue(rs.getString("payload"), HistoricalArchiveRecord.class);
                return new HistoricalArchiveOutboxEntry(
                        UUID.fromString(rs.getString("logical_event_id")),
                        payload,
                        rs.getInt("attempt_count")
                );
            } catch (Exception e) {
                throw new SQLException("Failed to deserialize historical_archive_outbox payload for logical_event_id="
                        + rs.getString("logical_event_id"), e);
            }
        };
    }

    @Override
    @Transactional
    public void insertPending(HistoricalArchiveRecord record) {
        UUID logicalEventId = HistoricalArchiveRecord.computeLogicalEventId(
                record.canonicalInstrumentId(), record.provider(), record.interval(),
                record.bucketStartTime(), record.sourceSystem(), record.archiveSequence());

        String payloadJson;
        try {
            payloadJson = objectMapper.writeValueAsString(record);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to serialize HistoricalArchiveRecord for canonical instrument "
                            + record.canonicalInstrumentId() + " bucket=" + record.bucketStartTime(), e);
        }

        String sql = """
            INSERT INTO historical_archive_outbox (
                logical_event_id, canonical_instrument_id, provider, instrument_token, timeframe,
                bucket_start_time, source_system, revision, source_job_id, source_chunk_id, payload, status
            ) VALUES (
                :logicalEventId, CAST(:canonicalId AS uuid), :provider, :token, :tf,
                :bucket, :sourceSystem, :revision, :sourceJobId, :sourceChunkId, CAST(:payload AS jsonb), 'PENDING'
            )
            ON CONFLICT (logical_event_id) DO NOTHING
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("logicalEventId", logicalEventId)
                .addValue("canonicalId", record.canonicalInstrumentId())
                .addValue("provider", record.provider())
                .addValue("token", record.providerInstrumentToken())
                .addValue("tf", record.interval())
                .addValue("bucket", Timestamp.from(record.bucketStartTime()))
                .addValue("sourceSystem", record.sourceSystem())
                .addValue("revision", record.archiveSequence())
                .addValue("sourceJobId", record.sourceJobId())
                .addValue("sourceChunkId", record.sourceChunkId())
                .addValue("payload", payloadJson);

        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public List<HistoricalArchiveOutboxEntry> claimBatch(int limit) {
        String sql = """
            UPDATE historical_archive_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE logical_event_id IN (
                SELECT logical_event_id FROM historical_archive_outbox
                WHERE status = 'PENDING'
                   OR (status = 'DISPATCHING' AND last_attempt_at < now() - INTERVAL '%s')
                ORDER BY created_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING logical_event_id, payload, attempt_count
        """.formatted(STALE_LEASE_INTERVAL);
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("limit", limit);
        return jdbcTemplate.query(sql, params, rowMapper);
    }

    @Override
    @Transactional
    public Optional<HistoricalArchiveOutboxEntry> claimByLogicalEventId(UUID logicalEventId) {
        String sql = """
            UPDATE historical_archive_outbox
            SET status = 'DISPATCHING', last_attempt_at = now()
            WHERE logical_event_id = :id
              AND (status = 'PENDING' OR (status = 'DISPATCHING' AND last_attempt_at < now() - INTERVAL '%s'))
            RETURNING logical_event_id, payload, attempt_count
        """.formatted(STALE_LEASE_INTERVAL);
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("id", logicalEventId);
        List<HistoricalArchiveOutboxEntry> result = jdbcTemplate.query(sql, params, rowMapper);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    @Transactional
    public void markPublished(UUID logicalEventId) {
        String sql = """
            UPDATE historical_archive_outbox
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
            UPDATE historical_archive_outbox
            SET attempt_count = attempt_count + 1,
                last_error = :error,
                status = CASE WHEN attempt_count + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END
            WHERE logical_event_id = :id
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", logicalEventId)
                .addValue("error", truncatedError)
                .addValue("maxAttempts", maxAttempts);
        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<ArchivePublicationCounts> countsForJob(UUID sourceJobId) {
        String sql = """
            SELECT
                COUNT(*) AS attempted,
                COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS confirmed,
                COUNT(*) FILTER (WHERE status = 'FAILED') AS unconfirmed
            FROM historical_archive_outbox
            WHERE source_job_id = :jobId
              AND source_system = :sourceSystem
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("jobId", sourceJobId)
                .addValue("sourceSystem", HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL);
        List<ArchivePublicationCounts> result = jdbcTemplate.query(sql, params, (rs, rowNum) -> new ArchivePublicationCounts(
                rs.getLong("attempted"), rs.getLong("confirmed"), rs.getLong("unconfirmed")
        ));
        if (result.isEmpty() || result.getFirst().attempted() == 0) {
            // Zero rows means either the job predates this outbox table (pre-migration legacy
            // job) or no archive publish was ever attempted for it -- either way, fabricating
            // a confident zero here would be indistinguishable from "nothing pending", so the
            // caller (HistoricalArchivePublicationTracker) falls back to the legacy
            // attempt-counter columns instead.
            return Optional.empty();
        }
        return Optional.of(result.getFirst());
    }
}
