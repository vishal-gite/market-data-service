package com.marketdata.candle.repository;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.metrics.CandleMetricsRecorder;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.instrument.canonical.CanonicalInstrumentIdResolver;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    private static final Logger log = LoggerFactory.getLogger(JdbcCandleRepository.class);

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final CanonicalInstrumentIdResolver canonicalIdResolver;
    private final LiveMarketDataProvider liveProvider;
    private final CandleMetricsRecorder metrics;

    public JdbcCandleRepository(
            NamedParameterJdbcTemplate jdbcTemplate,
            CanonicalInstrumentIdResolver canonicalIdResolver,
            LiveMarketDataProvider liveProvider,
            CandleMetricsRecorder metrics
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.canonicalIdResolver = canonicalIdResolver;
        this.liveProvider = liveProvider;
        this.metrics = metrics;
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

        // Part 1 / Task 1.1: `(bucket, instrument_token, timeframe)` is the only uniqueness key
        // on this hypertable -- it carries no provider dimension, so a live Kite instrument
        // token can numerically collide with an unrelated historical Dhan/AngelOne security id
        // in the same minute bucket (independent provider token namespaces). Without the WHERE
        // guard below, this upsert would unconditionally overwrite ANY existing row -- including
        // a HISTORICAL row for a different real-world instrument -- silently corrupting it and
        // mislabeling it as live Kite data. The guard only allows the write through when either
        // (a) the existing row is already a LIVE row (the normal incremental-build case), or
        // (b) canonical identity has been resolved on both sides and genuinely matches (the
        // existing historical row is proven to be the same instrument, so promoting it to the
        // authoritative live record is correct). Any other case is a genuine cross-provider
        // identity collision: the write is dropped (never silently merged) and surfaced via
        // CandleMetricsRecorder#recordCrossProviderIdentityConflict for operator follow-up.
        String sql = """
            INSERT INTO market_candles_1m (
                bucket, instrument_token, timeframe, open_price, high_price, low_price,
                close_price, volume, open_interest, tick_count, is_closed, is_synthetic,
                canonical_instrument_id
            ) VALUES (
                :bucket, :token, :tf, :open, :high, :low,
                :close, :volume, :oi, :ticks, :isClosed, :isSynthetic, :canonicalId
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
                source_updated_at = NOW(),
                canonical_instrument_id = COALESCE(EXCLUDED.canonical_instrument_id, market_candles_1m.canonical_instrument_id)
            WHERE market_candles_1m.data_source = 'LIVE'
               OR (
                    market_candles_1m.canonical_instrument_id IS NOT NULL
                    AND EXCLUDED.canonical_instrument_id IS NOT NULL
                    AND market_candles_1m.canonical_instrument_id = EXCLUDED.canonical_instrument_id
                  )
        """;

        List<MapSqlParameterSource> paramsList = new ArrayList<>(candles.size());
        List<CandleBar> orderedCandles = new ArrayList<>(candles.size());
        for (CandleBar c : candles) {
            TimeFrame tf = c.timeFrame() != null ? c.timeFrame() : TimeFrame.ONE_MINUTE;
            // Phase 3 (R6): resolve canonical identity from the same read-optimized,
            // in-memory cache already used for Kafka partitioning and tick persistence
            // (PersistenceEventListener). Only Kite is live in production today (Phase 2
            // scope), matching the existing assumption made there. A cache miss leaves
            // the column NULL on this write -- COALESCE above means it never regresses a
            // previously-resolved value back to NULL on a subsequent transient miss.
            UUID canonicalId = canonicalIdResolver.resolve(liveProvider.current(), c.instrumentToken())
                    .map(UUID::fromString)
                    .orElse(null);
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
                    .addValue("isSynthetic", c.isSynthetic())
                    .addValue("canonicalId", canonicalId, Types.OTHER);
            paramsList.add(params);
            orderedCandles.add(c);
        }

        int[] updateCounts = jdbcTemplate.batchUpdate(sql, paramsList.toArray(new MapSqlParameterSource[0]));
        if (updateCounts == null) {
            return;
        }
        for (int i = 0; i < updateCounts.length; i++) {
            // A 0-row result here means the row already existed and the WHERE guard above
            // rejected the write (genuine cross-provider/cross-instrument identity conflict),
            // NOT an ordinary successful no-op insert -- PostgreSQL's INSERT ... ON CONFLICT
            // always reports 1 affected row for either branch when the predicate matches.
            if (updateCounts[i] == 0) {
                CandleBar rejected = orderedCandles.get(i);
                log.warn("Rejected live candle upsert for instrument_token={} bucket={} timeframe={}: "
                                + "existing persisted row belongs to a different canonically-resolved "
                                + "instrument/provider (cross-provider token collision). Write dropped, "
                                + "not merged.",
                        rejected.instrumentToken(), rejected.bucketStartTime(), rejected.timeFrame());
                metrics.recordCrossProviderIdentityConflict("live");
            }
        }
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
    public int applyCorrection(CandleBar correctedCandle) {
        TimeFrame tf = correctedCandle.timeFrame() != null ? correctedCandle.timeFrame() : TimeFrame.ONE_MINUTE;
        String sql = """
            UPDATE market_candles_1m SET
                open_price = :open,
                high_price = :high,
                low_price = :low,
                close_price = :close,
                volume = :volume,
                open_interest = :oi,
                tick_count = :ticks,
                is_closed = :isClosed,
                correction_sequence = market_candles_1m.correction_sequence + 1
            WHERE instrument_token = :token
              AND bucket = :bucket
              AND timeframe = :tf
            RETURNING correction_sequence
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("open", correctedCandle.open())
                .addValue("high", correctedCandle.high())
                .addValue("low", correctedCandle.low())
                .addValue("close", correctedCandle.close())
                .addValue("volume", correctedCandle.volume())
                .addValue("oi", correctedCandle.openInterest(), Types.BIGINT)
                .addValue("ticks", correctedCandle.tickCount())
                .addValue("isClosed", correctedCandle.isClosed())
                .addValue("token", correctedCandle.instrumentToken())
                .addValue("bucket", Timestamp.from(correctedCandle.bucketStartTime()))
                .addValue("tf", tf.getCode());

        List<Integer> result = jdbcTemplate.query(sql, params, (rs, rowNum) -> rs.getInt("correction_sequence"));
        if (result.isEmpty()) {
            throw new IllegalStateException("Cannot apply correction: no persisted candle found for token="
                    + correctedCandle.instrumentToken() + " bucket=" + correctedCandle.bucketStartTime()
                    + " timeframe=" + tf.getCode());
        }
        return result.getFirst();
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