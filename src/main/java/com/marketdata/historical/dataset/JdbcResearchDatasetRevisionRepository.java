package com.marketdata.historical.dataset;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link ResearchDatasetRevisionRepository}. Backs
 * {@code research_dataset_revisions} (migration {@code V21__research_dataset_revisions.sql}).
 * Revisions are append-only once {@code PUBLISHED}; the only mutation this repository exposes
 * post-insert is the PUBLISHED -&gt; SUPERSEDED transition.
 */
@Repository
public class JdbcResearchDatasetRevisionRepository implements ResearchDatasetRevisionRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcResearchDatasetRevisionRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public ResearchDatasetRevision insertPublished(UUID researchDatasetId, int revisionNumber,
            int datasetSchemaVersion, Instant coveredFrom, Instant coveredTo,
            RevisionCompletenessStatus completenessStatus, String outputContentHash, UUID producedByJobId) {
        UUID id = UUID.randomUUID();
        String sql = """
            INSERT INTO research_dataset_revisions
                (id, research_dataset_id, revision_number, dataset_schema_version, covered_from, covered_to,
                 completeness_status, output_content_hash, status, produced_by_job_id, published_at)
            VALUES (:id, :researchDatasetId, :revisionNumber, :datasetSchemaVersion, :coveredFrom, :coveredTo,
                    :completenessStatus, :outputContentHash, 'PUBLISHED', :producedByJobId, now())
            """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", id, Types.OTHER)
                .addValue("researchDatasetId", researchDatasetId, Types.OTHER)
                .addValue("revisionNumber", revisionNumber)
                .addValue("datasetSchemaVersion", datasetSchemaVersion)
                .addValue("coveredFrom", Timestamp.from(coveredFrom))
                .addValue("coveredTo", Timestamp.from(coveredTo))
                .addValue("completenessStatus", completenessStatus.name())
                .addValue("outputContentHash", outputContentHash)
                .addValue("producedByJobId", producedByJobId, Types.OTHER));
        return findById(id).orElseThrow(() -> new IllegalStateException("revision row missing after insert"));
    }

    @Override
    public Optional<ResearchDatasetRevision> findLatestPublished(UUID researchDatasetId) {
        String sql = SELECT_COLUMNS
                + " WHERE research_dataset_id = :researchDatasetId AND status = 'PUBLISHED'"
                + " ORDER BY revision_number DESC LIMIT 1";
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("researchDatasetId", researchDatasetId, Types.OTHER),
                ROW_MAPPER).stream().findFirst();
    }

    @Override
    public List<ResearchDatasetRevision> findAllByDataset(UUID researchDatasetId) {
        String sql = SELECT_COLUMNS + " WHERE research_dataset_id = :researchDatasetId ORDER BY revision_number";
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("researchDatasetId", researchDatasetId, Types.OTHER),
                ROW_MAPPER);
    }

    @Override
    public void markSuperseded(UUID revisionId) {
        String sql = """
            UPDATE research_dataset_revisions SET status = 'SUPERSEDED'
            WHERE id = :id AND status = 'PUBLISHED'
            """;
        jdbcTemplate.update(sql, new MapSqlParameterSource().addValue("id", revisionId, Types.OTHER));
    }

    @Override
    public Optional<ResearchDatasetRevision> findById(UUID id) {
        String sql = SELECT_COLUMNS + " WHERE id = :id";
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER), ROW_MAPPER).stream()
                .findFirst();
    }

    private static final String SELECT_COLUMNS = """
        SELECT id, research_dataset_id, revision_number, dataset_schema_version, covered_from, covered_to,
               completeness_status, output_content_hash, status, produced_by_job_id, created_at, published_at
        FROM research_dataset_revisions
        """;

    private static final RowMapper<ResearchDatasetRevision> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        Timestamp publishedAt = rs.getTimestamp("published_at");
        return new ResearchDatasetRevision(
                (UUID) rs.getObject("id"),
                (UUID) rs.getObject("research_dataset_id"),
                rs.getInt("revision_number"),
                rs.getInt("dataset_schema_version"),
                rs.getTimestamp("covered_from").toInstant(),
                rs.getTimestamp("covered_to").toInstant(),
                RevisionCompletenessStatus.valueOf(rs.getString("completeness_status")),
                rs.getString("output_content_hash"),
                RevisionStatus.valueOf(rs.getString("status")),
                (UUID) rs.getObject("produced_by_job_id"),
                rs.getTimestamp("created_at").toInstant(),
                publishedAt == null ? null : publishedAt.toInstant()
        );
    };
}
