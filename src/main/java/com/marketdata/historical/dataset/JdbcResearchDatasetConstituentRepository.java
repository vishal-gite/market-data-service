package com.marketdata.historical.dataset;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.Types;
import java.util.List;
import java.util.UUID;

/**
 * JDBC-backed {@link ResearchDatasetConstituentRepository}. Backs
 * {@code research_dataset_constituents} (migration
 * {@code V22__research_dataset_constituents.sql}). Rows are inserted once, as part of the same
 * transaction that publishes the owning revision; never updated afterwards.
 */
@Repository
public class JdbcResearchDatasetConstituentRepository implements ResearchDatasetConstituentRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcResearchDatasetConstituentRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void insertAll(UUID researchDatasetRevisionId, List<ConstituentDeduplicator.Winner> dedupedWinners) {
        if (dedupedWinners.isEmpty()) {
            return;
        }
        String sql = """
            INSERT INTO research_dataset_constituents
                (research_dataset_revision_id, instrument_token, canonical_instrument_id, timeframe, trading_date,
                 availability_status, source_job_id, superseded_by_job_id, record_count)
            VALUES (:revisionId, :instrumentToken, :canonicalInstrumentId, :timeframe, :tradingDate,
                    :availabilityStatus, :sourceJobId, :supersededByJobId, :recordCount)
            """;
        MapSqlParameterSource[] batch = dedupedWinners.stream()
                .map(winner -> {
                    ConstituentContribution c = winner.contribution();
                    return new MapSqlParameterSource()
                            .addValue("revisionId", researchDatasetRevisionId, Types.OTHER)
                            .addValue("instrumentToken", c.instrumentToken())
                            .addValue("canonicalInstrumentId", c.canonicalInstrumentId(), Types.OTHER)
                            .addValue("timeframe", c.timeframe())
                            .addValue("tradingDate", java.sql.Date.valueOf(c.tradingDate()))
                            .addValue("availabilityStatus", c.availabilityStatus().name())
                            .addValue("sourceJobId", c.sourceJobId(), Types.OTHER)
                            .addValue("supersededByJobId", winner.supersededJobId(), Types.OTHER)
                            .addValue("recordCount", c.recordCount());
                })
                .toArray(MapSqlParameterSource[]::new);
        jdbcTemplate.batchUpdate(sql, batch);
    }

    @Override
    public List<ResearchDatasetConstituent> findByRevision(UUID researchDatasetRevisionId) {
        String sql = """
            SELECT id, research_dataset_revision_id, instrument_token, canonical_instrument_id, timeframe,
                   trading_date, availability_status, source_job_id, superseded_by_job_id, record_count
            FROM research_dataset_constituents WHERE research_dataset_revision_id = :revisionId
            ORDER BY instrument_token, timeframe, trading_date
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("revisionId", researchDatasetRevisionId, Types.OTHER),
                ROW_MAPPER);
    }

    private static final RowMapper<ResearchDatasetConstituent> ROW_MAPPER = (ResultSet rs, int rowNum) ->
            new ResearchDatasetConstituent(
                    rs.getLong("id"),
                    (UUID) rs.getObject("research_dataset_revision_id"),
                    rs.getLong("instrument_token"),
                    (UUID) rs.getObject("canonical_instrument_id"),
                    rs.getString("timeframe"),
                    rs.getDate("trading_date").toLocalDate(),
                    ConstituentAvailabilityStatus.valueOf(rs.getString("availability_status")),
                    (UUID) rs.getObject("source_job_id"),
                    (UUID) rs.getObject("superseded_by_job_id"),
                    rs.getInt("record_count")
            );
}
