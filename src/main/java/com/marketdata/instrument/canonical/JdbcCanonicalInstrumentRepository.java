package com.marketdata.instrument.canonical;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import com.marketdata.instrument.model.OptionType;

@Repository
public class JdbcCanonicalInstrumentRepository implements CanonicalInstrumentRepository {

    private final NamedParameterJdbcTemplate jdbcTemplate;

    public JdbcCanonicalInstrumentRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private static final RowMapper<CanonicalInstrument> ROW_MAPPER = (rs, rowNum) -> new CanonicalInstrument(
            rs.getObject("canonical_instrument_id", UUID.class),
            InstrumentClass.valueOf(rs.getString("instrument_class")),
            rs.getString("underlying"),
            rs.getDate("expiry_date") != null ? rs.getDate("expiry_date").toLocalDate() : null,
            rs.getBigDecimal("strike_price"),
            rs.getString("option_type") != null ? OptionType.valueOf(rs.getString("option_type")) : null,
            rs.getString("exchange"),
            rs.getString("segment"),
            rs.getInt("lot_size"),
            rs.getBigDecimal("tick_size"),
            rs.getString("trading_symbol"),
            CanonicalInstrumentStatus.valueOf(rs.getString("status")),
            rs.getDate("contract_valid_from") != null ? rs.getDate("contract_valid_from").toLocalDate() : null,
            rs.getDate("contract_valid_to") != null ? rs.getDate("contract_valid_to").toLocalDate() : null,
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    @Override
    @Transactional
    public boolean upsertIfAbsent(CanonicalInstrument instrument) {
        String checkSql = "SELECT 1 FROM canonical_instruments WHERE canonical_instrument_id = :id";
        List<Integer> existing = jdbcTemplate.query(checkSql,
                new MapSqlParameterSource("id", instrument.canonicalInstrumentId()),
                (rs, n) -> 1);
        if (!existing.isEmpty()) {
            return false;
        }
        String insertSql = """
            INSERT INTO canonical_instruments (
                canonical_instrument_id, instrument_class, underlying, expiry_date, strike_price,
                option_type, exchange, segment, lot_size, tick_size, trading_symbol, status,
                contract_valid_from, contract_valid_to, created_at, updated_at
            ) VALUES (
                :id, :instrumentClass, :underlying, :expiryDate, :strikePrice,
                :optionType, :exchange, :segment, :lotSize, :tickSize, :tradingSymbol, :status,
                :contractValidFrom, :contractValidTo, :createdAt, :updatedAt
            )
            ON CONFLICT (canonical_instrument_id) DO NOTHING
        """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", instrument.canonicalInstrumentId())
                .addValue("instrumentClass", instrument.instrumentClass().name())
                .addValue("underlying", instrument.underlying())
                .addValue("expiryDate", instrument.expiryDate() != null ? Date.valueOf(instrument.expiryDate()) : null)
                .addValue("strikePrice", instrument.strikePrice())
                .addValue("optionType", instrument.optionType() != null ? instrument.optionType().name() : null)
                .addValue("exchange", instrument.exchange())
                .addValue("segment", instrument.segment())
                .addValue("lotSize", instrument.lotSize())
                .addValue("tickSize", instrument.tickSize())
                .addValue("tradingSymbol", instrument.tradingSymbol())
                .addValue("status", instrument.status().name())
                .addValue("contractValidFrom", instrument.contractValidFrom() != null ? Date.valueOf(instrument.contractValidFrom()) : null)
                .addValue("contractValidTo", instrument.contractValidTo() != null ? Date.valueOf(instrument.contractValidTo()) : null)
                .addValue("createdAt", Timestamp.from(instrument.createdAt()))
                .addValue("updatedAt", Timestamp.from(instrument.updatedAt()));
        int rows = jdbcTemplate.update(insertSql, params);
        return rows > 0;
    }

    @Override
    public Optional<CanonicalInstrument> findById(UUID canonicalInstrumentId) {
        String sql = "SELECT * FROM canonical_instruments WHERE canonical_instrument_id = :id";
        List<CanonicalInstrument> rows = jdbcTemplate.query(sql, new MapSqlParameterSource("id", canonicalInstrumentId), ROW_MAPPER);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    @Override
    public List<CanonicalInstrument> findAll() {
        String sql = "SELECT * FROM canonical_instruments";
        return jdbcTemplate.query(sql, ROW_MAPPER);
    }
}
