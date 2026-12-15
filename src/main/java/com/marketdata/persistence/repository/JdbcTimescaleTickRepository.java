package com.marketdata.persistence.repository;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.candle.reconstruction.CommittedCandleStore;
import org.springframework.beans.factory.ObjectProvider;
import com.marketdata.persistence.entity.TickEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

@Repository
public class JdbcTimescaleTickRepository implements TimescaleTickRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcTimescaleTickRepository.class);

    private final JdbcTemplate jdbcTemplate;
    private final NamedParameterJdbcTemplate namedJdbcTemplate;
    private final ObjectMapper objectMapper;

    private final CommittedCandleStore candleStore;

    @Autowired
    public JdbcTimescaleTickRepository(JdbcTemplate jdbcTemplate, NamedParameterJdbcTemplate namedJdbcTemplate,
                                      ObjectMapper objectMapper, ObjectProvider<CommittedCandleStore> candleStore) {
        this(jdbcTemplate, namedJdbcTemplate, objectMapper, candleStore.getIfAvailable());
    }

    public JdbcTimescaleTickRepository(
            JdbcTemplate jdbcTemplate,
            NamedParameterJdbcTemplate namedJdbcTemplate,
            ObjectMapper objectMapper
    ) {
        this(jdbcTemplate, namedJdbcTemplate, objectMapper, (CommittedCandleStore) null);
    }

    private JdbcTimescaleTickRepository(JdbcTemplate jdbcTemplate, NamedParameterJdbcTemplate namedJdbcTemplate,
                                      ObjectMapper objectMapper, CommittedCandleStore candleStore) {
        this.candleStore = candleStore;
        this.jdbcTemplate = jdbcTemplate;
        this.namedJdbcTemplate = namedJdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public JdbcTimescaleTickRepository(
            JdbcTemplate jdbcTemplate,
            NamedParameterJdbcTemplate namedJdbcTemplate
    ) {
        this(jdbcTemplate, namedJdbcTemplate, new ObjectMapper().findAndRegisterModules());
    }

    private final RowMapper<TickEntity> tickRowMapper = (rs, rowNum) -> {
        Instant time = rs.getTimestamp("time").toInstant();
        Timestamp ingressTs = rs.getTimestamp("system_ingress_time");
        Instant systemIngressTime = ingressTs != null ? ingressTs.toInstant() : time;
        Timestamp exchTs = rs.getTimestamp("exchange_timestamp");
        Instant exchangeTime = exchTs != null ? exchTs.toInstant() : null;
        Timestamp lastTradedTs = null;
        try {
            lastTradedTs = rs.getTimestamp("last_traded_timestamp");
        } catch (SQLException ignored) {
        }
        Instant lastTradedTime = lastTradedTs != null ? lastTradedTs.toInstant() : null;

        UUID tickId = null;
        try {
            tickId = rs.getObject("tick_id", UUID.class);
        } catch (SQLException ignored) {
        }

        String canonicalInstrumentId = null;
        try {
            Object canonicalRaw = rs.getObject("canonical_instrument_id");
            canonicalInstrumentId = canonicalRaw != null ? canonicalRaw.toString() : null;
        } catch (SQLException ignored) {
        }

        return new TickEntity(
                tickId,
                time,
                systemIngressTime,
                rs.getLong("instrument_token"),
                rs.getBigDecimal("last_price"),
                rs.getObject("last_traded_quantity", Integer.class),
                rs.getObject("volume_traded", Long.class),
                rs.getBigDecimal("average_traded_price"),
                rs.getObject("open_interest", Long.class),
                rs.getObject("open_interest_day_high", Long.class),
                rs.getObject("open_interest_day_low", Long.class),
                rs.getObject("total_buy_quantity", Integer.class),
                rs.getObject("total_sell_quantity", Integer.class),
                exchangeTime,
                lastTradedTime,
                deserializeDepth(rs),
                canonicalInstrumentId
        );
    };

    private OrderBookDepth deserializeDepth(ResultSet rs) {
        try {
            String depthJson = rs.getString("market_depth");
            if (depthJson == null || depthJson.isBlank()) {
                return null;
            }
            return objectMapper.readValue(depthJson, OrderBookDepth.class);
        } catch (SQLException e) {
            return null;
        } catch (Exception e) {
            log.warn("Failed to deserialize market_depth JSONB column", e);
            return null;
        }
    }

    private String serializeDepth(OrderBookDepth depth) {
        if (depth == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(depth);
        } catch (Exception e) {
            log.warn("Failed to serialize OrderBookDepth to JSON", e);
            return null;
        }
    }

    private UUID parseCanonicalId(String canonicalInstrumentId) {
        if (canonicalInstrumentId == null || canonicalInstrumentId.isBlank()) {
            return null;
        }
        try {
            return UUID.fromString(canonicalInstrumentId);
        } catch (IllegalArgumentException e) {
            log.warn("Ignoring malformed canonical_instrument_id '{}' on tick persist (not a UUID)", canonicalInstrumentId);
            return null;
        }
    }

    @Override
    @Transactional
    public int batchInsertTicks(Collection<TickEntity> ticks) {
        if (ticks == null || ticks.isEmpty()) {
            return 0;
        }

        // Conflict key includes tick_id so multiple updates within the same second are preserved
        // while duplicate replays of the exact same tick are idempotently ignored.
        String sql = """
            INSERT INTO market_ticks (
                tick_id, time, system_ingress_time, instrument_token, last_price,
                last_traded_quantity, volume_traded, average_traded_price,
                open_interest, open_interest_day_high, open_interest_day_low,
                total_buy_quantity, total_sell_quantity, exchange_timestamp, market_depth,
                canonical_instrument_id, last_traded_timestamp
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?, ?)
            ON CONFLICT (time, instrument_token, tick_id) DO NOTHING
        """;

        int[][] batchResult = jdbcTemplate.batchUpdate(
                candleStore == null ? sql : sql
                        .replace("canonical_instrument_id, last_traded_timestamp", "canonical_instrument_id, last_traded_timestamp, candle_provider")
                        .replace("CAST(? AS jsonb), ?, ?)", "CAST(? AS jsonb), ?, ?, ?)"),
                ticks,
                ticks.size(),
                (PreparedStatement ps, TickEntity t) -> {
                    ps.setObject(1, t.tickId());
                    ps.setTimestamp(2, Timestamp.from(t.time()));
                    ps.setTimestamp(3, Timestamp.from(t.systemIngressTimestamp() != null ? t.systemIngressTimestamp() : t.time()));
                    ps.setLong(4, t.instrumentToken());
                    ps.setBigDecimal(5, t.lastPrice());
                    ps.setObject(6, t.lastTradedQuantity(), Types.INTEGER);
                    ps.setObject(7, t.volumeTraded(), Types.BIGINT);
                    ps.setObject(8, t.averageTradedPrice(), Types.NUMERIC);
                    ps.setObject(9, t.openInterest(), Types.BIGINT);
                    ps.setObject(10, t.openInterestDayHigh(), Types.BIGINT);
                    ps.setObject(11, t.openInterestDayLow(), Types.BIGINT);
                    ps.setObject(12, t.totalBuyQuantity(), Types.INTEGER);
                    ps.setObject(13, t.totalSellQuantity(), Types.INTEGER);
                    ps.setTimestamp(14, t.exchangeTimestamp() != null ? Timestamp.from(t.exchangeTimestamp()) : null);
                    String depthJson = serializeDepth(t.marketDepth());
                    if (depthJson != null) {
                        ps.setString(15, depthJson);
                    } else {
                        ps.setNull(15, Types.VARCHAR);
                    }
                    UUID canonicalId = parseCanonicalId(t.canonicalInstrumentId());
                    ps.setObject(16, canonicalId, Types.OTHER);
                    ps.setTimestamp(17, t.lastTradedTimestamp() != null ? Timestamp.from(t.lastTradedTimestamp()) : null);
                    if (candleStore != null) ps.setString(18, t.candleProvider());
                }
        );

        if (candleStore != null) candleStore.enqueue(ticks, batchResult);

        int successfulInserts = 0;
        if (batchResult != null) {
            for (int[] chunkCounts : batchResult) {
                if (chunkCounts != null) {
                    for (int count : chunkCounts) {
                        if (count >= 0 || count == Statement.SUCCESS_NO_INFO) {
                            successfulInserts++;
                        }
                    }
                }
            }
        }
        return successfulInserts;
    }

    @Override
    public List<TickEntity> findTicksByTokenAndTimeRange(long instrumentToken, Instant from, Instant to, int limit) {
        String sql = """
            SELECT * FROM market_ticks
            WHERE instrument_token = :token
              AND time >= :from
              AND time <= :to
            ORDER BY time DESC, system_ingress_time DESC
            LIMIT :limit
        """;

        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("token", instrumentToken)
                .addValue("from", Timestamp.from(from))
                .addValue("to", Timestamp.from(to))
                .addValue("limit", Math.min(limit, 10000));

        return namedJdbcTemplate.query(sql, params, tickRowMapper);
    }

    @Override
    @Transactional(readOnly = true)
    public long streamTicksByTimeRange(Instant from, Instant to, Consumer<TickEntity> consumer) {
        String sql = """
            SELECT * FROM market_ticks
            WHERE time >= ? AND time < ?
            ORDER BY instrument_token ASC, time ASC, system_ingress_time ASC
        """;

        AtomicLong counter = new AtomicLong(0);
        jdbcTemplate.query(
                con -> {
                    PreparedStatement ps = con.prepareStatement(sql);
                    ps.setTimestamp(1, Timestamp.from(from));
                    ps.setTimestamp(2, Timestamp.from(to));
                    ps.setFetchSize(5000);
                    return ps;
                },
                rs -> {
                    TickEntity entity = tickRowMapper.mapRow(rs, (int) counter.incrementAndGet());
                    if (entity != null) {
                        consumer.accept(entity);
                    }
                }
        );

        return counter.get();
    }
}