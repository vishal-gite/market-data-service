package com.marketdata.referencedata.indexcatalog;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcReferenceIndexCatalogRepository implements ReferenceIndexCatalogRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcReferenceIndexCatalogRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<ReferenceIndexCatalogEntry> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            return new ReferenceIndexCatalogEntry(
                    rs.getObject("canonical_instrument_id", UUID.class),
                    rs.getString("reference_code"),
                    ReferenceIndexCategory.valueOf(rs.getString("reference_category")),
                    rs.getString("description"),
                    rs.getTimestamp("registered_at").toInstant());
        } catch (RuntimeException e) {
            throw new SQLException("Failed to map reference_index_catalog row", e);
        }
    };

    @Override
    public void registerIfAbsent(UUID canonicalInstrumentId, String referenceCode, ReferenceIndexCategory category, String description) {
        String sql = """
            INSERT INTO reference_index_catalog (canonical_instrument_id, reference_code, reference_category, description)
            VALUES (:id, :code, :category, :description)
            ON CONFLICT (reference_code) DO NOTHING
        """;
        jdbcTemplate.update(sql, new MapSqlParameterSource()
                .addValue("id", canonicalInstrumentId)
                .addValue("code", referenceCode)
                .addValue("category", category.name())
                .addValue("description", description));
    }

    @Override
    public Optional<ReferenceIndexCatalogEntry> findByReferenceCode(String referenceCode) {
        List<ReferenceIndexCatalogEntry> result = jdbcTemplate.query(
                "SELECT * FROM reference_index_catalog WHERE reference_code = :code",
                new MapSqlParameterSource().addValue("code", referenceCode), ROW_MAPPER);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    public List<ReferenceIndexCatalogEntry> findAll() {
        return jdbcTemplate.query("SELECT * FROM reference_index_catalog ORDER BY reference_code", ROW_MAPPER);
    }
}
