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
                completed_at = EXCLUDED.completed_at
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
     * Batch 7: manifests that are locally staged (or were interrupted mid-upload by a prior
     * crash/restart, {@link ArchiveStatus#IN_PROGRESS}) and have not yet been durably promoted
     * to a verified remote object. Ordered oldest-first so promotion keeps pace with the
     * 30-day retention cutoff in {@code HypertableLifecycleScheduler} rather than always
     * racing to promote the newest day first. {@code FAILED} manifests are deliberately
     * excluded here -- a failed promotion is surfaced via logs/metrics for operator
     * investigation rather than silently retried forever on every scheduled run.
     */
    public List<ArchiveManifestEntity> findPendingRemotePromotion(String targetTable) {
        String sql = """
            SELECT * FROM archive_manifests
            WHERE target_table = :table AND status IN ('LOCAL_STAGED', 'IN_PROGRESS')
            ORDER BY trading_date ASC
        """;
        MapSqlParameterSource params = new MapSqlParameterSource().addValue("table", targetTable);
        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }
}