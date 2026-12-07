package com.marketdata.historical.dataset;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Types;
import java.util.List;
import java.util.UUID;

/** JDBC-backed {@link DatasetProcessingJobTaskRepository}. Backs {@code dataset_processing_job_tasks} (V39). */
@Repository
public class JdbcDatasetProcessingJobTaskRepository implements DatasetProcessingJobTaskRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcDatasetProcessingJobTaskRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void insertExpectedTasks(UUID jobId, List<ExpectedTask> tasks) {
        if (tasks.isEmpty()) {
            return;
        }
        String sql = """
            INSERT INTO dataset_processing_job_tasks (job_id, operation_id, canonical_instrument_id, trading_date)
            VALUES (:jobId, :operationId, :canonicalInstrumentId, :tradingDate)
            ON CONFLICT (job_id, operation_id) DO NOTHING
            """;
        MapSqlParameterSource[] batchParams = tasks.stream()
                .map(task -> new MapSqlParameterSource()
                        .addValue("jobId", jobId, Types.OTHER)
                        .addValue("operationId", task.operationId())
                        .addValue("canonicalInstrumentId", task.canonicalInstrumentId())
                        .addValue("tradingDate", task.tradingDate()))
                .toArray(MapSqlParameterSource[]::new);
        jdbcTemplate.batchUpdate(sql, batchParams);
    }

    @Override
    public List<ExpectedTask> findExpectedTasks(UUID jobId) {
        String sql = """
            SELECT operation_id, canonical_instrument_id, trading_date
            FROM dataset_processing_job_tasks
            WHERE job_id = :jobId
            """;
        return jdbcTemplate.query(sql, new MapSqlParameterSource().addValue("jobId", jobId, Types.OTHER),
                (rs, rowNum) -> new ExpectedTask(
                        rs.getString("operation_id"),
                        rs.getString("canonical_instrument_id"),
                        rs.getDate("trading_date").toLocalDate()));
    }
}
