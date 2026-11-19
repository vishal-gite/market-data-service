package com.marketdata.instrument.canonical;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JdbcProviderInstrumentMappingRepository implements ProviderInstrumentMappingRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcProviderInstrumentMappingRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<ProviderInstrumentMapping> ROW_MAPPER = (rs, rowNum) -> new ProviderInstrumentMapping(
            rs.getLong("id"),
            ProviderName.valueOf(rs.getString("provider")),
            rs.getString("provider_instrument_id"),
            rs.getObject("canonical_instrument_id", UUID.class),
            rs.getString("exchange"),
            rs.getString("segment"),
            rs.getLong("mapping_version"),
            rs.getTimestamp("effective_from").toInstant(),
            rs.getTimestamp("effective_to") != null ? rs.getTimestamp("effective_to").toInstant() : null,
            MappingSource.valueOf(rs.getString("mapping_source")),
            MappingStatus.valueOf(rs.getString("mapping_status")),
            ValidationStatus.valueOf(rs.getString("validation_status")),
            rs.getString("validation_violations") != null
                    ? Arrays.asList(rs.getString("validation_violations").split("\\|\\|", -1))
                    : List.of(),
            rs.getTimestamp("created_at").toInstant()
    );

    @Override
    public Optional<ProviderInstrumentMapping> findActiveMapping(ProviderName provider, String providerInstrumentId) {
        String sql = """
            SELECT * FROM provider_instrument_mappings
            WHERE provider = :provider AND provider_instrument_id = :token AND effective_to IS NULL
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("provider", provider.name())
                .addValue("token", providerInstrumentId);
        List<ProviderInstrumentMapping> rows = jdbcTemplate.query(sql, params, ROW_MAPPER);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    @Override
    public List<ProviderInstrumentMapping> findMappingHistory(ProviderName provider, String providerInstrumentId) {
        String sql = """
            SELECT * FROM provider_instrument_mappings
            WHERE provider = :provider AND provider_instrument_id = :token
            ORDER BY mapping_version ASC
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("provider", provider.name())
                .addValue("token", providerInstrumentId);
        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }

    @Override
    public List<ProviderInstrumentMapping> findAllActive() {
        String sql = "SELECT * FROM provider_instrument_mappings WHERE effective_to IS NULL";
        return jdbcTemplate.query(sql, ROW_MAPPER);
    }

    @Override
    @Transactional
    public void closeMapping(long mappingId, Instant effectiveTo, MappingStatus newStatus) {
        String sql = """
            UPDATE provider_instrument_mappings
            SET effective_to = :effectiveTo, mapping_status = :status
            WHERE id = :id
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("effectiveTo", Timestamp.from(effectiveTo))
                .addValue("status", newStatus.name())
                .addValue("id", mappingId);
        jdbcTemplate.update(sql, params);
    }

    @Override
    @Transactional
    public ProviderInstrumentMapping insert(ProviderInstrumentMapping mapping) {
        String sql = """
            INSERT INTO provider_instrument_mappings (
                provider, provider_instrument_id, canonical_instrument_id, exchange, segment,
                mapping_version, effective_from, effective_to, mapping_source, mapping_status,
                validation_status, validation_violations, created_at
            ) VALUES (
                :provider, :token, :canonicalId, :exchange, :segment,
                :version, :effectiveFrom, :effectiveTo, :source, :mappingStatus,
                :validationStatus, :violations, :createdAt
            )
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("provider", mapping.provider().name())
                .addValue("token", mapping.providerInstrumentId())
                .addValue("canonicalId", mapping.canonicalInstrumentId())
                .addValue("exchange", mapping.exchange())
                .addValue("segment", mapping.segment())
                .addValue("version", mapping.mappingVersion())
                .addValue("effectiveFrom", Timestamp.from(mapping.effectiveFrom()))
                .addValue("effectiveTo", mapping.effectiveTo() != null ? Timestamp.from(mapping.effectiveTo()) : null)
                .addValue("source", mapping.mappingSource().name())
                .addValue("mappingStatus", mapping.mappingStatus().name())
                .addValue("validationStatus", mapping.validationStatus().name())
                .addValue("violations", mapping.validationViolations().isEmpty() ? null : String.join("||", mapping.validationViolations()))
                .addValue("createdAt", Timestamp.from(mapping.createdAt()));

        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcTemplate.update(sql, params, keyHolder, new String[]{"id"});
        long id = keyHolder.getKey().longValue();
        return new ProviderInstrumentMapping(
                id, mapping.provider(), mapping.providerInstrumentId(), mapping.canonicalInstrumentId(),
                mapping.exchange(), mapping.segment(), mapping.mappingVersion(), mapping.effectiveFrom(),
                mapping.effectiveTo(), mapping.mappingSource(), mapping.mappingStatus(), mapping.validationStatus(),
                mapping.validationViolations(), mapping.createdAt()
        );
    }

    @Override
    public long nextMappingVersion(ProviderName provider, String providerInstrumentId) {
        String sql = """
            SELECT COALESCE(MAX(mapping_version), 0) FROM provider_instrument_mappings
            WHERE provider = :provider AND provider_instrument_id = :token
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("provider", provider.name())
                .addValue("token", providerInstrumentId);
        Long max = jdbcTemplate.queryForObject(sql, params, Long.class);
        return (max == null ? 0L : max) + 1;
    }

    @Override
    @Transactional
    public long appendSyncLog(ProviderName provider, String providerInstrumentId, String canonicalInstrumentId, MappingEntryStatus entryStatus) {
        String sql = """
            INSERT INTO mapping_sync_log (provider, provider_instrument_id, canonical_instrument_id, entry_status, recorded_at)
            VALUES (:provider, :token, :canonicalId, :status, :recordedAt)
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("provider", provider.name())
                .addValue("token", providerInstrumentId)
                .addValue("canonicalId", canonicalInstrumentId != null ? UUID.fromString(canonicalInstrumentId) : null)
                .addValue("status", entryStatus.name())
                .addValue("recordedAt", Timestamp.from(Instant.now()));
        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcTemplate.update(sql, params, keyHolder, new String[]{"sync_version"});
        return keyHolder.getKey().longValue();
    }

    @Override
    public long currentSyncVersion() {
        String sql = "SELECT COALESCE(MAX(sync_version), 0) FROM mapping_sync_log";
        Long max = jdbcTemplate.queryForObject(sql, new MapSqlParameterSource(), Long.class);
        return max == null ? 0L : max;
    }

    @Override
    public List<MappingSyncLogRow> findSyncLogSince(long baseVersion) {
        String sql = """
            SELECT * FROM mapping_sync_log WHERE sync_version > :baseVersion ORDER BY sync_version ASC
        """;
        MapSqlParameterSource params = new MapSqlParameterSource("baseVersion", baseVersion);
        return jdbcTemplate.query(sql, params, (rs, rowNum) -> new MappingSyncLogRow(
                rs.getLong("sync_version"),
                ProviderName.valueOf(rs.getString("provider")),
                rs.getString("provider_instrument_id"),
                rs.getObject("canonical_instrument_id") != null ? rs.getString("canonical_instrument_id") : null,
                MappingEntryStatus.valueOf(rs.getString("entry_status")),
                rs.getTimestamp("recorded_at").toInstant()
        ));
    }
}
