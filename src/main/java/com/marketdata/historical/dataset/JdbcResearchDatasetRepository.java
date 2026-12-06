package com.marketdata.historical.dataset;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC-backed {@link ResearchDatasetRepository}, following the same
 * {@code NamedParameterJdbcTemplate} + explicit {@link RowMapper} conventions used by
 * {@code JdbcDatasetManifestPublicationRepository} (Phase 4.3). Backs {@code research_datasets}
 * (migration {@code V19__research_datasets.sql}).
 */
@Repository
public class JdbcResearchDatasetRepository implements ResearchDatasetRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public JdbcResearchDatasetRepository(NamedParameterJdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public ResearchDataset getOrCreate(String datasetKey, Map<String, Object> instrumentScope,
            List<String> timeframeSet, String providerScope) {
        String insertSql = """
            INSERT INTO research_datasets (id, dataset_key, instrument_scope, timeframe_set, provider_scope)
            VALUES (:id, :datasetKey, CAST(:instrumentScope AS JSONB), :timeframeSet, :providerScope)
            ON CONFLICT (dataset_key) DO NOTHING
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", UUID.randomUUID(), Types.OTHER)
                .addValue("datasetKey", datasetKey)
                .addValue("instrumentScope", writeJson(instrumentScope))
                .addValue("timeframeSet", timeframeSet.toArray(new String[0]))
                .addValue("providerScope", providerScope);
        jdbcTemplate.update(insertSql, params);

        String selectSql = """
            SELECT id, dataset_key, instrument_scope, timeframe_set, provider_scope, created_at, latest_revision_number
            FROM research_datasets WHERE dataset_key = :datasetKey
            """;
        return jdbcTemplate.query(selectSql, new MapSqlParameterSource("datasetKey", datasetKey), ROW_MAPPER)
                .stream().findFirst()
                .orElseThrow(() -> new IllegalStateException("research_datasets row missing immediately after insert"));
    }

    @Override
    public Optional<ResearchDataset> findById(UUID id) {
        String sql = """
            SELECT id, dataset_key, instrument_scope, timeframe_set, provider_scope, created_at, latest_revision_number
            FROM research_datasets WHERE id = :id
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER), ROW_MAPPER)
                .stream().findFirst();
    }

    @Override
    public ResearchDataset lockForUpdate(UUID id) {
        String sql = """
            SELECT id, dataset_key, instrument_scope, timeframe_set, provider_scope, created_at, latest_revision_number
            FROM research_datasets WHERE id = :id FOR UPDATE
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("id", id, Types.OTHER), ROW_MAPPER)
                .stream().findFirst()
                .orElseThrow(() -> new IllegalArgumentException("No research_datasets row for id " + id));
    }

    @Override
    public void updateLatestRevisionNumber(UUID id, int newLatestRevisionNumber) {
        String sql = "UPDATE research_datasets SET latest_revision_number = :revisionNumber WHERE id = :id";
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("revisionNumber", newLatestRevisionNumber)
                .addValue("id", id, Types.OTHER));
    }

    @Override
    public List<ResearchDataset> findAll(int limit, int offset) {
        String sql = """
            SELECT id, dataset_key, instrument_scope, timeframe_set, provider_scope, created_at, latest_revision_number
            FROM research_datasets ORDER BY created_at DESC LIMIT :limit OFFSET :offset
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("limit", limit)
                .addValue("offset", offset), ROW_MAPPER);
    }

    @Override
    public long countAll() {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM research_datasets", new MapSqlParameterSource(), Long.class);
        return count == null ? 0L : count;
    }

    private String writeJson(Map<String, Object> value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Could not serialize instrument scope", e);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> readJson(String json) {
        try {
            return objectMapper.readValue(json, Map.class);
        } catch (Exception e) {
            throw new IllegalStateException("Could not deserialize instrument_scope column", e);
        }
    }

    private final RowMapper<ResearchDataset> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        java.sql.Array tfArray = rs.getArray("timeframe_set");
        List<String> timeframes = tfArray == null
                ? List.of()
                : List.of((String[]) tfArray.getArray());
        return new ResearchDataset(
                (UUID) rs.getObject("id"),
                rs.getString("dataset_key"),
                readJson(rs.getString("instrument_scope")),
                timeframes,
                rs.getString("provider_scope"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getInt("latest_revision_number")
        );
    };
}
