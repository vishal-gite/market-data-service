package com.marketdata.historical.derivation;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.Types;
import java.time.LocalDate;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcStalePartitionReprocessingLinkRepository implements StalePartitionReprocessingLinkRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcStalePartitionReprocessingLinkRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void insert(UUID processingJobId, long instrumentToken, LocalDate tradingDate, String timeframe,
            long claimedGeneration) {
        String sql = """
            INSERT INTO stale_partition_reprocessing_jobs
                (processing_job_id, instrument_token, trading_date, timeframe, claimed_generation)
            VALUES (:processingJobId, :instrumentToken, :tradingDate, :timeframe, :claimedGeneration)
            """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("processingJobId", processingJobId, Types.OTHER)
                .addValue("instrumentToken", instrumentToken)
                .addValue("tradingDate", Date.valueOf(tradingDate))
                .addValue("timeframe", timeframe)
                .addValue("claimedGeneration", claimedGeneration);
        jdbcTemplate.update(sql, params);
    }

    @Override
    public Optional<StalePartitionReprocessingLink> findByProcessingJobId(UUID processingJobId) {
        String sql = """
            SELECT processing_job_id, instrument_token, trading_date, timeframe, claimed_generation
            FROM stale_partition_reprocessing_jobs WHERE processing_job_id = :processingJobId
            """;
        return jdbcTemplate.query(sql,
                new MapSqlParameterSource().addValue("processingJobId", processingJobId, Types.OTHER),
                ROW_MAPPER).stream().findFirst();
    }

    private static final RowMapper<StalePartitionReprocessingLink> ROW_MAPPER = (ResultSet rs, int rowNum) ->
            new StalePartitionReprocessingLink(
                    (UUID) rs.getObject("processing_job_id"),
                    rs.getLong("instrument_token"),
                    rs.getDate("trading_date").toLocalDate(),
                    rs.getString("timeframe"),
                    rs.getLong("claimed_generation"));
}
