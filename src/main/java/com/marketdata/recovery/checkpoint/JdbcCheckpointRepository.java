package com.marketdata.recovery.checkpoint;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

@Repository
public class JdbcCheckpointRepository implements CheckpointRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcCheckpointRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<StreamCheckpoint> ROW_MAPPER = (rs, rowNum) -> new StreamCheckpoint(
            rs.getLong("instrument_token"),
            rs.getTimestamp("last_tick_time").toInstant(),
            rs.getTimestamp("last_candle_bucket") != null ? rs.getTimestamp("last_candle_bucket").toInstant() : null,
            rs.getLong("last_cumulative_volume"),
            rs.getLong("last_open_interest"),
            rs.getString("instance_id"),
            rs.getTimestamp("updated_at").toInstant()
    );

    @Override
    @Transactional
    public void upsertBatch(Collection<StreamCheckpoint> checkpoints) {
        if (checkpoints == null || checkpoints.isEmpty()) {
            return;
        }

        String sql = """
            INSERT INTO stream_checkpoints (
                instrument_token, last_tick_time, last_candle_bucket,
                last_cumulative_volume, last_open_interest, instance_id, updated_at
            ) VALUES (
                :token, :tickTime, :candleBucket,
                :volume, :oi, :instanceId, :updatedAt
            )
            ON CONFLICT (instrument_token) DO UPDATE SET
                last_tick_time = GREATEST(stream_checkpoints.last_tick_time, EXCLUDED.last_tick_time),
                last_candle_bucket = CASE
                    WHEN EXCLUDED.last_candle_bucket IS NULL THEN stream_checkpoints.last_candle_bucket
                    WHEN stream_checkpoints.last_candle_bucket IS NULL THEN EXCLUDED.last_candle_bucket
                    ELSE GREATEST(stream_checkpoints.last_candle_bucket, EXCLUDED.last_candle_bucket)
                END,
                last_cumulative_volume = CASE
                    WHEN EXCLUDED.last_tick_time >= stream_checkpoints.last_tick_time
                        THEN EXCLUDED.last_cumulative_volume
                    ELSE stream_checkpoints.last_cumulative_volume
                END,
                last_open_interest = CASE
                    WHEN EXCLUDED.last_tick_time >= stream_checkpoints.last_tick_time
                        THEN EXCLUDED.last_open_interest
                    ELSE stream_checkpoints.last_open_interest
                END,
                instance_id = EXCLUDED.instance_id,
                updated_at = EXCLUDED.updated_at
        """;

        List<MapSqlParameterSource> batch = new ArrayList<>(checkpoints.size());
        for (StreamCheckpoint cp : checkpoints) {
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("token", cp.instrumentToken())
                    .addValue("tickTime", Timestamp.from(cp.lastTickTime()))
                    .addValue("candleBucket", cp.lastCandleBucket() != null ? Timestamp.from(cp.lastCandleBucket()) : null)
                    .addValue("volume", cp.lastCumulativeVolume())
                    .addValue("oi", cp.lastOpenInterest())
                    .addValue("instanceId", cp.instanceId())
                    .addValue("updatedAt", Timestamp.from(cp.updatedAt()));
            batch.add(params);
        }

        jdbcTemplate.batchUpdate(sql, batch.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public Optional<StreamCheckpoint> findByToken(long instrumentToken) {
        String sql = "SELECT * FROM stream_checkpoints WHERE instrument_token = :token";
        List<StreamCheckpoint> list = jdbcTemplate.query(
                sql,
                new MapSqlParameterSource("token", instrumentToken),
                ROW_MAPPER
        );
        return list.isEmpty() ? Optional.empty() : Optional.of(list.getFirst());
    }

    @Override
    public List<StreamCheckpoint> findAll() {
        String sql = "SELECT * FROM stream_checkpoints";
        return jdbcTemplate.query(sql, ROW_MAPPER);
    }
}