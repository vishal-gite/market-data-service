package com.marketdata.historical.dataset;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link ResearchDatasetRevisionPublicationRepository}, mirroring
 * {@code JdbcDatasetManifestPublicationRepository} exactly. Backs
 * {@code research_dataset_revision_publications} (migration
 * {@code V28__research_dataset_revision_publications.sql}).
 */
@Repository
public class JdbcResearchDatasetRevisionPublicationRepository implements ResearchDatasetRevisionPublicationRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcResearchDatasetRevisionPublicationRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public Optional<ResearchDatasetRevisionPublicationRecord> find(UUID researchDatasetRevisionId,
            ResearchDatasetRevisionEventType eventType) {
        String sql = """
            SELECT research_dataset_revision_id, event_type, status, attempt_count, last_error, created_at, updated_at
            FROM research_dataset_revision_publications
            WHERE research_dataset_revision_id = :revisionId AND event_type = :eventType
            """;
        return jdbcTemplate.query(sql, identityParams(researchDatasetRevisionId, eventType), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public void recordAttempt(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType) {
        String sql = """
            INSERT INTO research_dataset_revision_publications (
                research_dataset_revision_id, event_type, status, attempt_count, last_error, created_at, updated_at
            ) VALUES (
                :revisionId, :eventType, 'PENDING', 1, NULL, now(), now()
            )
            ON CONFLICT (research_dataset_revision_id, event_type) DO UPDATE SET
                attempt_count = research_dataset_revision_publications.attempt_count + 1,
                status = CASE WHEN research_dataset_revision_publications.status = 'PUBLISHED'
                              THEN research_dataset_revision_publications.status ELSE 'PENDING' END,
                updated_at = now()
            """;
        jdbcTemplate.update(sql, identityParams(researchDatasetRevisionId, eventType));
    }

    @Override
    public void markPublished(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType) {
        String sql = """
            UPDATE research_dataset_revision_publications
            SET status = 'PUBLISHED', last_error = NULL, updated_at = now()
            WHERE research_dataset_revision_id = :revisionId AND event_type = :eventType
            """;
        jdbcTemplate.update(sql, identityParams(researchDatasetRevisionId, eventType));
    }

    @Override
    public void markFailed(UUID researchDatasetRevisionId, ResearchDatasetRevisionEventType eventType, String error) {
        String sql = """
            UPDATE research_dataset_revision_publications
            SET status = 'FAILED', last_error = :error, updated_at = now()
            WHERE research_dataset_revision_id = :revisionId AND event_type = :eventType AND status <> 'PUBLISHED'
            """;
        MapSqlParameterSource params = identityParams(researchDatasetRevisionId, eventType)
                .addValue("error", truncate(error));
        jdbcTemplate.update(sql, params);
    }

    @Override
    public List<ResearchDatasetRevisionPublicationRecord> findRetryable(int maxAttempts, Instant olderThan) {
        String sql = """
            SELECT research_dataset_revision_id, event_type, status, attempt_count, last_error, created_at, updated_at
            FROM research_dataset_revision_publications
            WHERE status IN ('PENDING', 'FAILED')
              AND attempt_count < :maxAttempts
              AND updated_at < :olderThan
            ORDER BY updated_at
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("maxAttempts", maxAttempts)
                .addValue("olderThan", Timestamp.from(olderThan));
        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }

    private static MapSqlParameterSource identityParams(UUID researchDatasetRevisionId,
            ResearchDatasetRevisionEventType eventType) {
        return new MapSqlParameterSource()
                .addValue("revisionId", researchDatasetRevisionId, Types.OTHER)
                .addValue("eventType", eventType.name());
    }

    private static String truncate(String error) {
        if (error == null) {
            return null;
        }
        return error.length() > 2000 ? error.substring(0, 2000) : error;
    }

    private static final RowMapper<ResearchDatasetRevisionPublicationRecord> ROW_MAPPER = new RowMapper<>() {
        @Override
        public ResearchDatasetRevisionPublicationRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new ResearchDatasetRevisionPublicationRecord(
                    (UUID) rs.getObject("research_dataset_revision_id"),
                    ResearchDatasetRevisionEventType.valueOf(rs.getString("event_type")),
                    ResearchDatasetRevisionPublicationStatus.valueOf(rs.getString("status")),
                    rs.getInt("attempt_count"),
                    rs.getString("last_error"),
                    rs.getTimestamp("created_at").toInstant(),
                    rs.getTimestamp("updated_at").toInstant()
            );
        }
    };
}
