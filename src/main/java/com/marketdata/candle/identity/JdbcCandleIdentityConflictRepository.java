package com.marketdata.candle.identity;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public class JdbcCandleIdentityConflictRepository implements CandleIdentityConflictRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcCandleIdentityConflictRepository.class);

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcCandleIdentityConflictRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<CandleIdentityConflict> ROW_MAPPER = new RowMapper<>() {
        @Override
        public CandleIdentityConflict mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new CandleIdentityConflict(
                    rs.getObject("id", UUID.class),
                    rs.getString("conflict_path"),
                    rs.getLong("instrument_token"),
                    rs.getTimestamp("bucket").toInstant(),
                    rs.getString("timeframe"),
                    rs.getString("existing_data_source"),
                    rs.getString("existing_source_provider"),
                    (UUID) rs.getObject("existing_canonical_instrument_id"),
                    rs.getString("candidate_source_provider"),
                    (UUID) rs.getObject("candidate_canonical_instrument_id"),
                    rs.getBigDecimal("candidate_open_price"),
                    rs.getBigDecimal("candidate_high_price"),
                    rs.getBigDecimal("candidate_low_price"),
                    rs.getBigDecimal("candidate_close_price"),
                    (Long) rs.getObject("candidate_volume"),
                    (Long) rs.getObject("candidate_open_interest")
            );
        }
    };

    @Override
    // Runs in its own, independent transaction (REQUIRES_NEW) so a failure recording this
    // best-effort audit row can never roll back the caller's actual candle upsert -- and,
    // conversely, so the audit row is still durably committed even if something downstream in
    // the caller's own transaction later fails and rolls back.
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void record(CandleIdentityConflict conflict) {
        String sql = """
            INSERT INTO candle_identity_conflicts (
                id, conflict_path, instrument_token, bucket, timeframe,
                existing_data_source, existing_source_provider, existing_canonical_instrument_id,
                candidate_source_provider, candidate_canonical_instrument_id,
                candidate_open_price, candidate_high_price, candidate_low_price, candidate_close_price,
                candidate_volume, candidate_open_interest
            ) VALUES (
                :id, :path, :token, :bucket, :tf,
                :existingSource, :existingProvider, :existingCanonicalId,
                :candidateProvider, :candidateCanonicalId,
                :open, :high, :low, :close, :volume, :oi
            )
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", conflict.id())
                .addValue("path", conflict.conflictPath())
                .addValue("token", conflict.instrumentToken())
                .addValue("bucket", Timestamp.from(conflict.bucket()))
                .addValue("tf", conflict.timeframe())
                .addValue("existingSource", conflict.existingDataSource())
                .addValue("existingProvider", conflict.existingSourceProvider())
                .addValue("existingCanonicalId", conflict.existingCanonicalInstrumentId(), Types.OTHER)
                .addValue("candidateProvider", conflict.candidateSourceProvider())
                .addValue("candidateCanonicalId", conflict.candidateCanonicalInstrumentId(), Types.OTHER)
                .addValue("open", conflict.candidateOpen())
                .addValue("high", conflict.candidateHigh())
                .addValue("low", conflict.candidateLow())
                .addValue("close", conflict.candidateClose())
                .addValue("volume", conflict.candidateVolume(), Types.BIGINT)
                .addValue("oi", conflict.candidateOpenInterest(), Types.BIGINT);
        try {
            jdbcTemplate.update(sql, params);
        } catch (RuntimeException e) {
            // Best-effort: never let a failure to persist this audit row surface as a failure
            // of the candle upsert that triggered it -- the WARN log + metric already emitted
            // by the caller remain the fallback signal in that (rare) case.
            log.error("Failed to durably record candle identity conflict for instrument_token={} bucket={}: {}",
                    conflict.instrumentToken(), conflict.bucket(), e.getMessage(), e);
        }
    }

    @Override
    public List<CandleIdentityConflict> findUnresolved(int limit) {
        String sql = """
            SELECT * FROM candle_identity_conflicts
            WHERE resolved = FALSE
            ORDER BY detected_at ASC
            LIMIT :limit
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource("limit", limit), ROW_MAPPER);
    }

    @Override
    @Transactional
    public void markResolved(UUID id, String resolutionNote) {
        String sql = """
            UPDATE candle_identity_conflicts
            SET resolved = TRUE, resolution_note = :note, resolved_at = :now
            WHERE id = :id
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("note", resolutionNote)
                .addValue("now", Timestamp.from(Instant.now())));
    }
}
