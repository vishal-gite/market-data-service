package com.marketdata.referencedata.rate;

import com.marketdata.referencedata.common.ReferenceAvailabilityStatus;
import com.marketdata.referencedata.common.ReferenceValidationStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Repository
public class JdbcRiskFreeRateRepository implements RiskFreeRateRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcRiskFreeRateRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<RiskFreeRateObservation> ROW_MAPPER = (ResultSet rs, int rowNum) -> {
        try {
            Timestamp pub = rs.getTimestamp("publication_timestamp");
            return new RiskFreeRateObservation(
                    rs.getString("series_id"),
                    rs.getString("source_organization"),
                    rs.getString("source_series_id"),
                    rs.getString("currency"),
                    RateCategory.valueOf(rs.getString("rate_category")),
                    rs.getString("tenor"),
                    rs.getDate("observation_date").toLocalDate(),
                    rs.getDate("effective_date").toLocalDate(),
                    pub == null ? null : pub.toInstant(),
                    rs.getTimestamp("availability_timestamp").toInstant(),
                    rs.getBigDecimal("observed_rate"),
                    rs.getString("rate_units"),
                    rs.getString("quoting_convention"),
                    rs.getString("source_reference"),
                    rs.getTimestamp("retrieval_timestamp").toInstant(),
                    rs.getInt("revision"),
                    ReferenceValidationStatus.valueOf(rs.getString("validation_status")),
                    ReferenceAvailabilityStatus.valueOf(rs.getString("availability_status")),
                    rs.getString("source_lineage"));
        } catch (RuntimeException e) {
            throw new SQLException("Failed to map risk_free_rate_observations row", e);
        }
    };

    @Override
    @Transactional
    public RiskFreeRateObservation upsertRevision(RiskFreeRateImportRequest request, ReferenceValidationStatus validationStatus) {
        // Row-lock the latest existing revision for this (seriesId, observationDate) so two
        // concurrent imports of the same observation cannot both decide to append a new
        // revision, and so a concurrent reader never observes a half-written revision.
        String lockSql = """
            SELECT * FROM risk_free_rate_observations
            WHERE series_id = :seriesId AND observation_date = :obsDate
            ORDER BY revision DESC LIMIT 1 FOR UPDATE
        """;
        List<RiskFreeRateObservation> existing = jdbcTemplate.query(lockSql, new MapSqlParameterSource()
                .addValue("seriesId", request.seriesId()).addValue("obsDate", request.observationDate()), ROW_MAPPER);

        if (!existing.isEmpty() && isIdenticalContent(existing.getFirst(), request)) {
            // Idempotent repeat import: identical content, no new revision.
            return existing.getFirst();
        }

        int nextRevision = existing.isEmpty() ? 1 : existing.getFirst().revision() + 1;
        Instant retrievalTimestamp = Instant.now();
        String insertSql = """
            INSERT INTO risk_free_rate_observations (
                series_id, source_organization, source_series_id, currency, rate_category, tenor,
                observation_date, effective_date, publication_timestamp, availability_timestamp,
                observed_rate, rate_units, quoting_convention, source_reference, retrieval_timestamp,
                revision, validation_status, availability_status, source_lineage
            ) VALUES (
                :seriesId, :sourceOrg, :sourceSeriesId, :currency, :rateCategory, :tenor,
                :obsDate, :effDate, :pubTs, :availTs, :rate, :units, :convention, :sourceRef, :retrievalTs,
                :revision, :validationStatus, 'AVAILABLE', :lineage
            )
        """;
        jdbcTemplate.update(insertSql, new MapSqlParameterSource()
                .addValue("seriesId", request.seriesId())
                .addValue("sourceOrg", request.sourceOrganization())
                .addValue("sourceSeriesId", request.sourceSeriesId())
                .addValue("currency", request.currency())
                .addValue("rateCategory", request.rateCategory().name())
                .addValue("tenor", request.tenor())
                .addValue("obsDate", request.observationDate())
                .addValue("effDate", request.effectiveDate())
                .addValue("pubTs", request.publicationTimestamp() == null ? null : Timestamp.from(request.publicationTimestamp()))
                .addValue("availTs", Timestamp.from(request.availabilityTimestamp()))
                .addValue("rate", request.observedRate())
                .addValue("units", request.rateUnits())
                .addValue("convention", request.quotingConvention())
                .addValue("sourceRef", request.sourceReference())
                .addValue("retrievalTs", Timestamp.from(retrievalTimestamp))
                .addValue("revision", nextRevision)
                .addValue("validationStatus", validationStatus.name())
                .addValue("lineage", request.sourceLineage()));

        return new RiskFreeRateObservation(
                request.seriesId(), request.sourceOrganization(), request.sourceSeriesId(), request.currency(),
                request.rateCategory(), request.tenor(), request.observationDate(), request.effectiveDate(),
                request.publicationTimestamp(), request.availabilityTimestamp(), request.observedRate(),
                request.rateUnits(), request.quotingConvention(), request.sourceReference(), retrievalTimestamp,
                nextRevision, validationStatus, ReferenceAvailabilityStatus.AVAILABLE, request.sourceLineage());
    }

    private static boolean isIdenticalContent(RiskFreeRateObservation existing, RiskFreeRateImportRequest request) {
        return numericEquals(existing.observedRate(), request.observedRate())
                && Objects.equals(existing.rateUnits(), request.rateUnits())
                && Objects.equals(existing.quotingConvention(), request.quotingConvention())
                && Objects.equals(existing.currency(), request.currency())
                && Objects.equals(existing.effectiveDate(), request.effectiveDate())
                && Objects.equals(existing.availabilityTimestamp(), request.availabilityTimestamp());
    }

    private static boolean numericEquals(java.math.BigDecimal a, java.math.BigDecimal b) {
        if (a == null || b == null) return a == b;
        return a.compareTo(b) == 0;
    }

    @Override
    public Optional<RiskFreeRateObservation> findLatestAsOf(String seriesId, Instant asOfKnowledgeTimestamp) {
        String sql = """
            SELECT * FROM risk_free_rate_observations
            WHERE series_id = :seriesId
              AND availability_timestamp <= :asOf
              AND validation_status != 'INVALID'
            ORDER BY availability_timestamp DESC, observation_date DESC, revision DESC
            LIMIT 1
        """;
        List<RiskFreeRateObservation> result = jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("seriesId", seriesId).addValue("asOf", Timestamp.from(asOfKnowledgeTimestamp)), ROW_MAPPER);
        return result.isEmpty() ? Optional.empty() : Optional.of(result.getFirst());
    }

    @Override
    public Optional<RiskFreeRateObservation> findLatestApplicable(String seriesId, LocalDate valuationDate, Instant knownBy) {
        String sql = """
            SELECT * FROM risk_free_rate_observations
            WHERE series_id = :seriesId
              AND observation_date <= :valuationDate AND effective_date <= :valuationDate
              AND availability_timestamp <= :knownBy AND retrieval_timestamp <= :knownBy
              AND (publication_timestamp IS NULL OR publication_timestamp <= :knownBy)
              AND validation_status = 'VALID'
            ORDER BY observation_date DESC, revision DESC LIMIT 1
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("seriesId", seriesId).addValue("valuationDate", valuationDate)
                .addValue("knownBy", knownBy.atOffset(java.time.ZoneOffset.UTC)), ROW_MAPPER).stream().findFirst();
    }

    @Override
    public Optional<RiskFreeRateObservation> findObservationAsOf(String seriesId, LocalDate observationDate, Instant knownBy) {
        String sql = """
            SELECT * FROM risk_free_rate_observations
            WHERE series_id = :seriesId AND observation_date = :date
              AND availability_timestamp <= :knownBy AND retrieval_timestamp <= :knownBy
              AND (publication_timestamp IS NULL OR publication_timestamp <= :knownBy)
              AND validation_status = 'VALID'
            ORDER BY revision DESC LIMIT 1
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("seriesId", seriesId).addValue("date", observationDate)
                .addValue("knownBy", knownBy.atOffset(java.time.ZoneOffset.UTC)), ROW_MAPPER).stream().findFirst();
    }

    @Override
    public List<RiskFreeRateObservation> findHistory(String seriesId, int limit) {
        String sql = """
            SELECT * FROM risk_free_rate_observations
            WHERE series_id = :seriesId
            ORDER BY observation_date DESC, revision DESC
            LIMIT :limit
        """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource()
                .addValue("seriesId", seriesId).addValue("limit", limit), ROW_MAPPER);
    }

    @Override
    public int findLatestRevision(String seriesId, LocalDate observationDate) {
        String sql = """
            SELECT COALESCE(MAX(revision), 0) FROM risk_free_rate_observations
            WHERE series_id = :seriesId AND observation_date = :obsDate
        """;
        Integer result = jdbcTemplate.queryForObject(sql, new MapSqlParameterSource()
                .addValue("seriesId", seriesId).addValue("obsDate", observationDate), Integer.class);
        return result == null ? 0 : result;
    }
}
