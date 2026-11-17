package com.marketdata.candle.repository;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.*;

@Repository
public class JdbcCandleRepository implements CandleRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcCandleRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<CandleBar> ROW_MAPPER = new RowMapper<>() {
        @Override
        public CandleBar mapRow(ResultSet rs, int rowNum) throws SQLException {
            Instant bucket = rs.getTimestamp("bucket").toInstant();
            String tfCode = rs.getString("timeframe");
            TimeFrame tf = resolveTimeFrame(tfCode);
            boolean isSynthetic = rs.getBoolean("is_synthetic");

            return new CandleBar(
                    rs.getLong("instrument_token"),
                    bucket,
                    bucket.plus(tf.getDuration()),
                    tf,
                    rs.getBigDecimal("open_price"),
                    rs.getBigDecimal("high_price"),
                    rs.getBigDecimal("low_price"),
                    rs.getBigDecimal("close_price"),
                    rs.getLong("volume"),
                    rs.getObject("open_interest", Long.class),
                    rs.getInt("tick_count"),
                    rs.getBoolean("is_closed"),
                    isSynthetic,
                    Instant.now()
            );
        }
    };

    private static TimeFrame resolveTimeFrame(String code) {
        if (code == null || code.isBlank()) {
            return TimeFrame.ONE_MINUTE;
        }
        for (TimeFrame tf : TimeFrame.values()) {
            if (tf.getCode().equalsIgnoreCase(code) || tf.name().equalsIgnoreCase(code)) {
                return tf;
            }
        }
        return TimeFrame.ONE_MINUTE;
    }

    @Override
    @Transactional
    public void upsert(CandleBar candle) {
        upsertBatch(Collections.singletonList(candle));
    }

    @Override
    @Transactional
    public void upsertBatch(Collection<CandleBar> candles) {
        if (candles == null || candles.isEmpty()) return;

        String sql = """
            INSERT INTO market_candles_1m (
                bucket, instrument_token, timeframe, open_price, high_price, low_price,
                close_price, volume, open_interest, tick_count, is_closed, is_synthetic
            ) VALUES (
                :bucket, :token, :tf, :open, :high, :low,
                :close, :volume, :oi, :ticks, :isClosed, :isSynthetic
            )
            ON CONFLICT (bucket, instrument_token, timeframe) DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = GREATEST(market_candles_1m.high_price, EXCLUDED.high_price),
                low_price = LEAST(market_candles_1m.low_price, EXCLUDED.low_price),
                close_price = EXCLUDED.close_price,
                volume = EXCLUDED.volume,
                open_interest = EXCLUDED.open_interest,
                tick_count = EXCLUDED.tick_count,
                is_closed = EXCLUDED.is_closed,
                is_synthetic = EXCLUDED.is_synthetic,
                data_source = 'LIVE',
                source_provider = 'LIVE',
                source_updated_at = NOW()
        """;

        List<MapSqlParameterSource> paramsList = new ArrayList<>(candles.size());
        for (CandleBar c : candles) {
            TimeFrame tf = c.timeFrame() != null ? c.timeFrame() : TimeFrame.ONE_MINUTE;
            MapSqlParameterSource params = new MapSqlParameterSource()
                    .addValue("bucket", Timestamp.from(c.bucketStartTime()))
                    .addValue("token", c.instrumentToken())
                    .addValue("tf", tf.getCode())
                    .addValue("open", c.open())
                    .addValue("high", c.high())
                    .addValue("low", c.low())
                    .addValue("close", c.close())
                    .addValue("volume", c.volume())
                    .addValue("oi", c.openInterest(), Types.BIGINT)
                    .addValue("ticks", c.tickCount())
                    .addValue("isClosed", c.isClosed())
                    .addValue("isSynthetic", c.isSynthetic());
            paramsList.add(params);
        }

        jdbcTemplate.batchUpdate(sql, paramsList.toArray(new MapSqlParameterSource[0]));
    }

    @Override
    public Optional<CandleBar> findByTokenAndBucket(long instrumentToken, Instant bucket, TimeFrame timeFrame) {
        TimeFrame tf = timeFrame != null ? timeFrame : TimeFrame.ONE_MINUTE;
        String sql = """
            SELECT * FROM market_candles_1m
            WHERE instrument_token = :token
              AND bucket = :bucket
              AND timeframe = :tf
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("bucket", Timestamp.from(bucket))
                .addValue("tf", tf.getCode());

        List<CandleBar> results = jdbcTemplate.query(sql, params, ROW_MAPPER);
        return results.isEmpty() ? Optional.empty() : Optional.of(results.getFirst());
    }

    @Override
    public List<CandleBar> findHistoricalRange(long instrumentToken, Instant from, Instant to, TimeFrame timeFrame) {
        TimeFrame tf = timeFrame != null ? timeFrame : TimeFrame.ONE_MINUTE;
        String sql = """
            SELECT * FROM market_candles_1m
            WHERE instrument_token = :token
              AND timeframe = :tf
              AND bucket >= :from
              AND bucket <= :to
            ORDER BY bucket ASC
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("tf", tf.getCode())
                .addValue("from", Timestamp.from(from))
                .addValue("to", Timestamp.from(to));

        return jdbcTemplate.query(sql, params, ROW_MAPPER);
    }

    @Override
    @Transactional
    public void saveCorrection(CandleCorrectionRecord record) {
        String sql = """
            INSERT INTO candle_corrections (
                id, instrument_token, bucket_start, timeframe,
                old_close, new_close, reason, applied_at
            ) VALUES (
                :id, :token, :bucket, :tf,
                :oldClose, :newClose, :reason, :appliedAt
            )
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", record.correctionId())
                .addValue("token", record.instrumentToken())
                .addValue("bucket", Timestamp.from(record.bucketStartTime()))
                .addValue("tf", record.timeFrame().getCode())
                .addValue("oldClose", record.originalCandle().close())
                .addValue("newClose", record.correctedCandle().close())
                .addValue("reason", record.reason())
                .addValue("appliedAt", Timestamp.from(record.appliedAt()));

        jdbcTemplate.update(sql, params);
    }
}