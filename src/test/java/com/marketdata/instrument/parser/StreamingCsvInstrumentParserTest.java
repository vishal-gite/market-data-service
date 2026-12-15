package com.marketdata.instrument.parser;

import com.marketdata.instrument.model.InstrumentType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class StreamingCsvInstrumentParserTest {

    @Test
    void parsesNonTradableIndexWithZeroTickSizeAndLotSize() {
        String csv = """
                instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
                273417,1068,MCXGOLDEX,MCXGOLDEX,0,,0,0,0,EQ,INDICES,MCX
                """;

        InstrumentParser.ParsedMasterResult result = new StreamingCsvInstrumentParser().parse(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                UUID.randomUUID()
        );

        assertEquals(1, result.totalProcessedCount());
        assertEquals(InstrumentType.INDEX, result.instruments().getFirst().instrumentType());
        assertEquals(0, result.instruments().getFirst().tickSize().signum());
        assertEquals(0, result.instruments().getFirst().lotSize());
    }

    @Test
    void normalizesTheKiteZeroStrikeSentinelOnlyForFutures() {
        String csv = """
                instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
                101,101,SYNTH-FUT,NIFTY,0,2026-12-29,0,0.10,65,FUT,NFO-FUT,NFO
                102,102,SYNTH-CE,NIFTY,0,2026-12-29,25000,0.05,65,CE,NFO-OPT,NFO
                """;
        var parsed = new StreamingCsvInstrumentParser().parse(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)), UUID.randomUUID());
        org.junit.jupiter.api.Assertions.assertNull(parsed.derivatives().getFirst().strikePrice());
        assertEquals(25000, parsed.derivatives().getLast().strikePrice().intValueExact());
    }
}
