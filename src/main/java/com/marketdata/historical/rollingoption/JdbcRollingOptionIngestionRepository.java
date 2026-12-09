package com.marketdata.historical.rollingoption;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.model.BackfillJobState;
import com.marketdata.historical.repository.ArchivePublicationCounts;
import com.marketdata.instrument.model.OptionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcRollingOptionIngestionRepository implements RollingOptionIngestionRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcRollingOptionIngestionRepository.class);

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public JdbcRollingOptionIngestionRepository(NamedParameterJdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    private static final RowMapper<RollingOptionIngestionJob> JOB_ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            @SuppressWarnings("unchecked")
            List<String> strikes = new com.fasterxml.jackson.databind.ObjectMapper()
                    .readValue(rs.getString("strike_selections"), List.class);
            @SuppressWarnings("unchecked")
            List<String> fieldNames = new com.fasterxml.jackson.databind.ObjectMapper()
                    .readValue(rs.getString("required_fields"), List.class);
            return new RollingOptionIngestionJob(
                    rs.getObject("job_id", UUID.class),
                    rs.getString("provider"),
                    rs.getString("underlying_security_id"),
                    rs.getString("exchange_segment"),
                    rs.getString("instrument_type"),
                    RollingOptionExpiryFlag.valueOf(rs.getString("expiry_flag")),
                    rs.getInt("expiry_code"),
                    strikes,
                    OptionType.valueOf(rs.getString("option_type")),
                    rs.getInt("interval_minutes"),
                    fieldNames.stream().map(RollingOptionDataField::valueOf).toList(),
                    rs.getDate("start_date").toLocalDate(),
                    rs.getDate("end_date").toLocalDate(),
                    rs.getInt("total_chunks"),
                    rs.getInt("completed_chunks"),
                    rs.getLong("total_observations_persisted"),
                    BackfillJobState.valueOf(rs.getString("state")),
                    rs.getString("error_message"),
                    rs.getTimestamp("created_at").toInstant(),
                    rs.getTimestamp("updated_at").toInstant()
            );
        } catch (Exception e) {
            throw new SQLException("Failed to deserialize rolling_option_ingestion_jobs row", e);
        }
    };

    @Override
    @Transactional
    public void createJob(RollingOptionIngestionJob job) {
        try {
            String sql = """
                INSERT INTO rolling_option_ingestion_jobs (
                    job_id, provider, underlying_security_id, exchange_segment, instrument_type,
                    expiry_flag, expiry_code, strike_selections, option_type, interval_minutes,
                    required_fields, start_date, end_date, total_chunks, completed_chunks,
                    total_observations_persisted, state, error_message, created_at, updated_at
                ) VALUES (
                    :jobId, :provider, :underlyingId, :exchange, :instrumentType,
                    :expiryFlag, :expiryCode, CAST(:strikes AS jsonb), :optionType, :interval,
                    CAST(:fields AS jsonb), :startDate, :endDate, :totalChunks, :completedChunks,
                    :totalObservations, :state, :error, :createdAt, :updatedAt
                )
            """;
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("jobId", job.jobId())
                    .addValue("provider", job.provider())
                    .addValue("underlyingId", job.underlyingSecurityId())
                    .addValue("exchange", job.exchangeSegment())
                    .addValue("instrumentType", job.instrumentType())
                    .addValue("expiryFlag", job.expiryFlag().name())
                    .addValue("expiryCode", job.expiryCode())
                    .addValue("strikes", objectMapper.writeValueAsString(job.strikeSelections()))
                    .addValue("optionType", job.optionType().name())
                    .addValue("interval", job.intervalMinutes())
                    .addValue("fields", objectMapper.writeValueAsString(
                            job.requiredFields().stream().map(Enum::name).toList()))
                    .addValue("startDate", job.startDate())
                    .addValue("endDate", job.endDate())
                    .addValue("totalChunks", job.totalChunks())
                    .addValue("completedChunks", job.completedChunks())
                    .addValue("totalObservations", job.totalObservationsPersisted())
                    .addValue("state", job.state().name())
                    .addValue("error", job.errorMessage())
                    .addValue("createdAt", Timestamp.from(job.createdAt()))
                    .addValue("updatedAt", Timestamp.from(job.updatedAt()));
            jdbcTemplate.update(sql, params);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to create rolling-option ingestion job " + job.jobId(), e);
        }
    }

    @Override
    public Optional<RollingOptionIngestionJob> findJobById(UUID jobId) {
        String sql = "SELECT * FROM rolling_option_ingestion_jobs WHERE job_id = :jobId";
        List<RollingOptionIngestionJob> result = jdbcTemplate.query(
                sql, new MapSqlParameterSource().addValue("jobId", jobId), JOB_ROW_MAPPER);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    public List<RollingOptionIngestionJob> findResumableJobs() {
        String sql = """
            SELECT * FROM rolling_option_ingestion_jobs
            WHERE state IN ('SUBMITTED', 'IN_PROGRESS', 'PARTIALLY_FAILED')
            ORDER BY created_at ASC
        """;
        return jdbcTemplate.query(sql, JOB_ROW_MAPPER);
    }

    @Override
    @Transactional
    public void reconcileJobProgress(UUID jobId, BackfillJobState state, String errorMessage) {
        String sql = """
            UPDATE rolling_option_ingestion_jobs
            SET state = :state,
                error_message = :error,
                completed_chunks = (
                    SELECT COUNT(*) FROM rolling_option_chunk_executions
                    WHERE job_id = :jobId AND status = 'SUCCESS'
                ),
                total_observations_persisted = (
                    SELECT COALESCE(SUM(observations_received), 0) FROM rolling_option_chunk_executions
                    WHERE job_id = :jobId AND status = 'SUCCESS'
                ),
                updated_at = now()
            WHERE job_id = :jobId
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("jobId", jobId).addValue("state", state.name()).addValue("error", errorMessage));
    }

    @Override
    @Transactional
    public boolean cancelJob(UUID jobId) {
        String sql = """
            UPDATE rolling_option_ingestion_jobs
            SET state = 'CANCELLED', updated_at = now()
            WHERE job_id = :jobId AND state NOT IN ('COMPLETED', 'CANCELLED')
        """;
        int updated = jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("jobId", jobId));
        return updated > 0;
    }

    @Override
    public List<RollingOptionChunkTask> findSuccessfulChunks(UUID jobId, String strike) {
        String sql = """
            SELECT chunk_id, chunk_start_date, chunk_end_date FROM rolling_option_chunk_executions
            WHERE job_id = :jobId AND strike = :strike AND status = 'SUCCESS'
            ORDER BY chunk_start_date ASC
        """;
        List<RollingOptionChunkTask> rows = jdbcTemplate.query(sql, new MapSqlParameterSource()
                        .addValue("jobId", jobId).addValue("strike", strike),
                (rs, rowNum) -> new RollingOptionChunkTask(
                        rs.getObject("chunk_id", UUID.class), strike, rowNum,
                        rs.getDate("chunk_start_date").toLocalDate(), rs.getDate("chunk_end_date").toLocalDate()));
        return rows;
    }

    @Override
    @Transactional
    public void recordChunkAudit(
            UUID chunkId, UUID jobId, String strike, String optionType,
            LocalDate from, LocalDate to, int observationsReceived, long durationMs,
            String status, String failureReason
    ) {
        String sql = """
            INSERT INTO rolling_option_chunk_executions (
                chunk_id, job_id, strike, option_type, chunk_start_date, chunk_end_date,
                observations_received, execution_duration_ms, status, failure_reason, executed_at
            ) VALUES (
                :chunkId, :jobId, :strike, :optionType, :from, :to,
                :observations, :durationMs, :status, :failureReason, now()
            )
            ON CONFLICT (chunk_id) DO UPDATE SET
                job_id = EXCLUDED.job_id,
                observations_received = EXCLUDED.observations_received,
                execution_duration_ms = EXCLUDED.execution_duration_ms,
                status = EXCLUDED.status,
                failure_reason = EXCLUDED.failure_reason,
                executed_at = now()
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("chunkId", chunkId).addValue("jobId", jobId).addValue("strike", strike)
                .addValue("optionType", optionType).addValue("from", from).addValue("to", to)
                .addValue("observations", observationsReceived).addValue("durationMs", durationMs)
                .addValue("status", status).addValue("failureReason", failureReason));
    }

    @Override
    @Transactional
    public UUID batchUpsertObservationsWithArchiveIntent(
            Collection<RollingOptionObservation> observations, UUID sourceJobId, UUID sourceChunkId,
            UUID rollingSeriesId, int schemaVersion, int intervalMinutes
    ) {
        if (observations != null && !observations.isEmpty()) {
            String sql = """
                INSERT INTO rolling_option_observations (
                    rolling_series_id, provider, underlying_security_id, exchange_segment,
                    instrument_type, expiry_flag, expiry_code, strike, option_type, interval_minutes,
                    observation_time, trading_date, open_price, high_price, low_price, close_price,
                    volume, open_interest, actual_strike, underlying_spot, implied_volatility,
                    source_job_id, source_chunk_id, schema_version
                ) VALUES (
                    :seriesId, :provider, :underlyingId, :exchange, :instrumentType, :expiryFlag,
                    :expiryCode, :strike, :optionType, :interval, :obsTime, :tradingDate, :open, :high,
                    :low, :close, :volume, :oi, :actualStrike, :spot, :iv, :jobId, :chunkId, :schemaVersion
                )
                ON CONFLICT (rolling_series_id, observation_time, schema_version) DO UPDATE SET
                    open_price = EXCLUDED.open_price,
                    high_price = EXCLUDED.high_price,
                    low_price = EXCLUDED.low_price,
                    close_price = EXCLUDED.close_price,
                    volume = EXCLUDED.volume,
                    open_interest = EXCLUDED.open_interest,
                    actual_strike = EXCLUDED.actual_strike,
                    underlying_spot = EXCLUDED.underlying_spot,
                    implied_volatility = EXCLUDED.implied_volatility,
                    source_job_id = EXCLUDED.source_job_id,
                    source_chunk_id = EXCLUDED.source_chunk_id,
                    revision = CASE WHEN (
                        rolling_option_observations.open_price IS DISTINCT FROM EXCLUDED.open_price
                        OR rolling_option_observations.high_price IS DISTINCT FROM EXCLUDED.high_price
                        OR rolling_option_observations.low_price IS DISTINCT FROM EXCLUDED.low_price
                        OR rolling_option_observations.close_price IS DISTINCT FROM EXCLUDED.close_price
                        OR rolling_option_observations.volume IS DISTINCT FROM EXCLUDED.volume
                        OR rolling_option_observations.open_interest IS DISTINCT FROM EXCLUDED.open_interest
                        OR rolling_option_observations.actual_strike IS DISTINCT FROM EXCLUDED.actual_strike
                        OR rolling_option_observations.underlying_spot IS DISTINCT FROM EXCLUDED.underlying_spot
                        OR rolling_option_observations.implied_volatility
                            IS DISTINCT FROM EXCLUDED.implied_volatility
                    ) THEN rolling_option_observations.revision + 1 ELSE rolling_option_observations.revision END
            """;
            List<MapSqlParameterSource> batch = new ArrayList<>();
            for (RollingOptionObservation o : observations) {
                batch.add(new MapSqlParameterSource()
                        .addValue("seriesId", rollingSeriesId)
                        .addValue("provider", o.sourceProvider())
                        .addValue("underlyingId", o.underlyingSecurityId())
                        .addValue("exchange", o.exchangeSegment())
                        .addValue("instrumentType", o.instrumentType())
                        .addValue("expiryFlag", o.expiryFlag().name())
                        .addValue("expiryCode", o.expiryCode())
                        .addValue("strike", o.strike())
                        .addValue("optionType", o.optionType().name())
                        .addValue("interval", intervalMinutes)
                        .addValue("obsTime", Timestamp.from(o.observationTime()))
                        .addValue("tradingDate", LocalDate.ofInstant(o.observationTime(),
                                java.time.ZoneId.of("Asia/Kolkata")))
                        .addValue("open", o.open(), Types.NUMERIC)
                        .addValue("high", o.high(), Types.NUMERIC)
                        .addValue("low", o.low(), Types.NUMERIC)
                        .addValue("close", o.close(), Types.NUMERIC)
                        .addValue("volume", o.volume(), Types.BIGINT)
                        .addValue("oi", o.openInterest(), Types.BIGINT)
                        .addValue("actualStrike", o.actualStrike(), Types.NUMERIC)
                        .addValue("spot", o.underlyingSpot(), Types.NUMERIC)
                        .addValue("iv", o.impliedVolatility(), Types.NUMERIC)
                        .addValue("jobId", sourceJobId)
                        .addValue("chunkId", sourceChunkId)
                        .addValue("schemaVersion", schemaVersion));
            }
            jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
        }

        // Durable archival intent in the SAME transaction (Task 2.3/2.4's atomicity requirement,
        // reapplied from Batch 2's R1.10 outbox precedent). Part 5 / A2 fix: logicalEventId is now
        // derived from (sourceChunkId, schemaVersion, maxRevisionInChunk) rather than just
        // (sourceChunkId, schemaVersion). revision only increments (see the upsert above) when an
        // observation's actual value genuinely changed, so a true retry of identical data keeps
        // the same logicalEventId -- ON CONFLICT DO NOTHING on the outbox remains a correct no-op
        // -- while a genuine provider correction bumps revision, producing a NEW logicalEventId
        // and therefore a NEW outbox row/archive event carrying the corrected values, instead of
        // being silently dropped by the prior pure-identity key.
        int maxRevision = 0;
        if (observations != null && !observations.isEmpty()) {
            Integer result = jdbcTemplate.queryForObject(
                    "SELECT COALESCE(MAX(revision), 0) FROM rolling_option_observations WHERE source_chunk_id = :chunkId",
                    new MapSqlParameterSource().addValue("chunkId", sourceChunkId), Integer.class);
            maxRevision = result == null ? 0 : result;
        }
        UUID logicalEventId = UUID.nameUUIDFromBytes(
                (sourceChunkId + "|" + schemaVersion + "|" + maxRevision).getBytes(StandardCharsets.UTF_8));
        try {
            RollingOptionArchiveEvent event = new RollingOptionArchiveEvent(
                    logicalEventId, rollingSeriesId,
                    RollingOptionArchiveEvent.DATASET_CATEGORY_ATM_RELATIVE_ROLLING_OPTION,
                    sourceJobId, sourceChunkId, schemaVersion, intervalMinutes,
                    observations == null ? List.of() : List.copyOf(observations), Instant.now());
            String payloadJson = objectMapper.writeValueAsString(event);
            String outboxSql = """
                INSERT INTO rolling_option_publication_outbox (
                    logical_event_id, rolling_series_id, source_job_id, source_chunk_id,
                    observation_count, payload, status
                ) VALUES (
                    :logicalEventId, :seriesId, :jobId, :chunkId, :count, CAST(:payload AS jsonb), 'PENDING'
                )
                ON CONFLICT (logical_event_id) DO NOTHING
            """;
            jdbcTemplate.update(outboxSql, new MapSqlParameterSource()
                    .addValue("logicalEventId", logicalEventId)
                    .addValue("seriesId", rollingSeriesId)
                    .addValue("jobId", sourceJobId)
                    .addValue("chunkId", sourceChunkId)
                    .addValue("count", observations == null ? 0 : observations.size())
                    .addValue("payload", payloadJson));
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to record durable rolling-option archival intent for chunk " + sourceChunkId, e);
        }
        return logicalEventId;
    }

    @Override
    public Optional<ArchivePublicationCounts> findArchivePublicationCounts(UUID jobId) {
        String sql = """
            SELECT
                COUNT(*) AS attempted,
                COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS confirmed,
                COUNT(*) FILTER (WHERE status = 'FAILED') AS unconfirmed
            FROM rolling_option_publication_outbox
            WHERE source_job_id = :jobId
        """;
        List<ArchivePublicationCounts> result = jdbcTemplate.query(sql,
                new MapSqlParameterSource().addValue("jobId", jobId),
                (rs, rowNum) -> new ArchivePublicationCounts(
                        rs.getLong("attempted"), rs.getLong("confirmed"), rs.getLong("unconfirmed")));
        if (result.isEmpty() || result.getFirst().attempted() == 0) {
            return Optional.empty();
        }
        return Optional.of(result.getFirst());
    }
}
