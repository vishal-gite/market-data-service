package com.marketdata.historical.dhan;

import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

@Repository
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "dhan")
public class JdbcDhanInstrumentMappingRepository implements DhanInstrumentMappingRepository {
    private final NamedParameterJdbcTemplate jdbc;

    public JdbcDhanInstrumentMappingRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public java.util.List<DhanInstrumentMapping> findByInstrumentToken(long instrumentToken) {
        return jdbc.query("""
                SELECT instrument_token, version_id, security_id, exchange_segment, dhan_instrument,
                       identity_exchange, identity_segment, identity_underlying, identity_symbol,
                       identity_instrument_type, identity_expiry, identity_strike, identity_option_right,
                       identity_lot_size, identity_tick_size
                FROM dhan_historical_instrument_mappings
                WHERE instrument_token = :token
                """, new MapSqlParameterSource("token", instrumentToken), (rs, row) ->
                new DhanInstrumentMapping(
                        rs.getLong("instrument_token"),
                        rs.getObject("version_id", java.util.UUID.class),
                        rs.getString("security_id"),
                        rs.getString("exchange_segment"),
                        rs.getString("dhan_instrument"),
                        rs.getString("identity_exchange"),
                        rs.getString("identity_segment"),
                        rs.getString("identity_underlying"),
                        rs.getString("identity_symbol"),
                        InstrumentType.valueOf(rs.getString("identity_instrument_type")),
                        rs.getDate("identity_expiry") == null ? null : rs.getDate("identity_expiry").toLocalDate(),
                        rs.getBigDecimal("identity_strike"),
                        rs.getString("identity_option_right") == null ? null
                                : OptionType.valueOf(rs.getString("identity_option_right")),
                        rs.getInt("identity_lot_size"),
                        rs.getBigDecimal("identity_tick_size")
                ));
    }
}
