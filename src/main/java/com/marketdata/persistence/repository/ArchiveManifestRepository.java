package com.marketdata.persistence.repository;

import com.marketdata.persistence.entity.ArchiveManifestEntity;
import com.marketdata.persistence.entity.ArchiveStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class ArchiveManifestRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public ArchiveManifestRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<ArchiveManifestEntity> ROW_MAPPER = (rs, rowNum) -> new ArchiveManifestEntity(
            rs.getObject("manifest_id", UUID.class),
            rs.getDate("trading_date").toLocalDate(),
            rs.getString("target_table"),
            rs.getString("storage_uri"),
            rs.getLong("record_count"),
            rs.getLong("compressed_size_bytes"),
            rs.getString("checksum_sha256"),
            ArchiveStatus.valueOf(rs.getString("status")),
            rs.getString("error_message"),
            rs.getTimestamp("started_at").toInstant(),
            rs.getTimestamp("completed_at") != null ? rs.getTimestamp("completed_at").toInstant() : null
    );

    @Transactional
    public void save(ArchiveManifestEntity entity) {
        String sql = """
            INSERT INTO archive_manifests (
                manifest_id, trading_date, target_table, storage_uri,
                record_count, compressed_size_bytes, checksum_sha256,
                status, error_message, started_at, completed_at
            ) VALUES (
                :id, :date, :table, :uri,
                :count, :size, :checksum,
                :status, :err, :started, :completed
            )
            ON CONFLICT (manifest_id) DO UPDATE SET
                record_count = EXCLUDED.record_count,
                compressed_size_bytes = EXCLUDED.compressed_size_bytes,
                checksum_sha256 = EXCLUDED.checksum_sha256,
                status = EXCLUDED.status,
                error_message = EXCLUDED.error_message,
                completed_at = EXCLUDED.completed_at,
                storage_uri = EXCLUDED.storage_uri
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", entity.manifestId())
                .addValue("date", Date.valueOf(entity.tradingDate()))
                .addValue("table", entity.targetTable())
                .addValue("uri", entity.storageUri())
                .addValue("count", entity.recordCount())
                .addValue("size", entity.compressedSizeBytes())
                .addValue("checksum", entity.checksumSha256())
                .addValue("status", entity.status().name())
                .addValue("err", entity.errorMessage())
                .addValue("started", Timestamp.from(entity.startedAt()))
                .addValue("completed", entity.completedAt() != null ? Timestamp.from(entity.completedAt()) : null);

        jdbcTemplate.update(sql, params);
    }

    public Optional<ArchiveManifestEntity> findVerifiedManifest(LocalDate tradingDate, String targetTable) {
        String sql = """
            SELECT * FROM archive_manifests
            WHERE trading_date = :date AND target_table = :table AND status = 'VERIFIED'
            LIMIT 1
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("date", Date.valueOf(tradingDate))
                .addValue("table", targetTable);

        List<ArchiveManifestEntity> list = jdbcTemplate.query(sql, params, ROW_MAPPER);
        return list.isEmpty() ? Optional.empty() : Optional.of(list.getFirst());
    }

    /**
     * Part 5 (Prompt 5 of 5) / B3: atomically claims every manifest eligible for remote
     * promotion -- {@code LOCAL_STAGED} (never attempted), a stale {@code IN_PROGRESS} (an
     * earlier promotion crashed mid-flight and its lease has expired), or a {@code FAILED}
     * manifest that has not yet exhausted {@code maxAttempts} and whose last attempt is older
     * than {@code backoffMinutes} -- ordered oldest-trading-date-first. The claim itself (the
     * {@code UPDATE ... WHERE ... FOR UPDATE SKIP LOCKED} subquery) is a single atomic
     * statement, so two concurrent scheduler runs can never select and promote the same
     * manifest twice.
     *
     * <p>Superseded the former {@code findPendingRemotePromotion}, which permanently excluded
     * {@code FAILED} manifests (no retry path for a transient remote-storage outage) and had no
     * concurrency protection at all.</p>
     */
    @Transactional
    public List<ArchiveManifestEntity> claimPendingRemotePromotions(
            String targetTable, int maxAttempts, int staleInProgressMinutes, int failedBackoffMinutes) {
        String sql = """
            WITH claimed AS (
            UPDATE archive_manifests
            SET status = 'IN_PROGRESS',
                promotion_attempts = promotion_attempts + 1,
                last_attempt_at = now()
            WHERE manifest_id IN (
                SELECT manifest_id FROM archive_manifests
                WHERE target_table = :table
                  AND (
                    status = 'LOCAL_STAGED'
                    OR (status = 'IN_PROGRESS'
                        AND (last_attempt_at IS NULL OR last_attempt_at < now() - make_interval(mins => :staleMinutes)))
                    OR (status = 'FAILED'
                        AND promotion_attempts < :maxAttempts
                        AND (last_attempt_at IS NULL OR last_attempt_at < now() - make_interval(mins => :backoffMinutes)))
                  )
                ORDER BY trading_date ASC
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            )
            SELECT * FROM claimed ORDER BY trading_date, manifest_id
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("table", targetTable)
                .addValue("maxAttempts", maxAttempts)
                .addValue("staleMinutes", staleInProgressMinutes)
                .addValue("backoffMinutes", failedBackoffMinutes);
        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }
}