package com.marketdata.instrument.angelone;

import com.marketdata.connectivity.angelone.AngelOneExchangeType;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.model.OptionType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Fixture rows are copied verbatim (shape, key names and value formats) from a live download of
 * {@code https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json},
 * except {@code MALFORMED_EXPIRY}, which is a deliberately corrupted variant of {@code FUTURE}.
 */
class AngelOneScripMasterParserTest {

    static final String INDEX = """
            {"token":"99926000","symbol":"Nifty 50","name":"NIFTY","expiry":"","strike":"0.000000","lotsize":"1","instrumenttype":"AMXIDX","exch_seg":"NSE","tick_size":"0.000000","freeze_qty":"0","is_cas_enabled":false}""";
    static final String EQUITY = """
            {"token":"2885","symbol":"RELIANCE-EQ","name":"RELIANCE","expiry":"","strike":"-1.000000","lotsize":"1","instrumenttype":"","exch_seg":"NSE","tick_size":"10.000000","freeze_qty":"67662","is_cas_enabled":true}""";
    static final String OPTION = """
            {"token":"35213","symbol":"NIFTYNXT5023NOV2662400PE","name":"NIFTYNXT50","expiry":"23NOV2026","strike":"6240000.000000","lotsize":"25","instrumenttype":"OPTIDX","exch_seg":"NFO","tick_size":"5.000000","freeze_qty":"601","is_cas_enabled":false}""";
    static final String FUTURE = """
            {"token":"54746","symbol":"BANKNIFTY25JAN27FUT","name":"BANKNIFTY","expiry":"25JAN2027","strike":"-1.000000","lotsize":"30","instrumenttype":"FUTIDX","exch_seg":"NFO","tick_size":"20.000000","freeze_qty":"901","is_cas_enabled":false}""";
    static final String CURRENCY_OPTION = """
            {"token":"10034","symbol":"GBPINR26DEC119.25CE","name":"GBPINR","expiry":"29DEC2026","strike":"1192500000.000000","lotsize":"1","instrumenttype":"OPTCUR","exch_seg":"CDS","tick_size":"25000.000000","freeze_qty":"10000","is_cas_enabled":false}""";
    static final String MCX_OPTION = """
            {"token":"554894","symbol":"SILVER27NOV26283000CE","name":"SILVER","expiry":"27NOV2026","strike":"28300000.000000","lotsize":"30","instrumenttype":"OPTFUT","exch_seg":"MCX","tick_size":"50.000000","freeze_qty":"600","is_cas_enabled":false}""";
    static final String NCO_UNSUPPORTED = """
            {"token":"121601","symbol":"GOLD27JAN168500CE","name":"GOLD","expiry":"29JAN2027","strike":"16850000.000000","lotsize":"1","instrumenttype":"OPTFUT","exch_seg":"NCO","tick_size":"50.000000","freeze_qty":"10","is_cas_enabled":false}""";
    static final String NCDEX_NON_NUMERIC = """
            {"token":"BARLEYJPR20NOV2026","symbol":"BARLEYJPR20NOV2026","name":"BARLEYJPR","expiry":"20NOV2026","strike":"-1.000000","lotsize":"10","instrumenttype":"FUTCOM","exch_seg":"NCDEX","tick_size":"50.000000","freeze_qty":"500","is_cas_enabled":false}""";
    static final String UNDERLYING_UNSUPPORTED = """
            {"token":"1","symbol":"USDINR","name":"USDINR","expiry":"","strike":"-1.000000","lotsize":"1","instrumenttype":"UNDCUR","exch_seg":"CDS","tick_size":"25000.000000","freeze_qty":"999","is_cas_enabled":false}""";
    static final String MALFORMED_EXPIRY = """
            {"token":"54747","symbol":"BANKNIFTYXFUT","name":"BANKNIFTY","expiry":"2027-01-25","strike":"-1.000000","lotsize":"30","instrumenttype":"FUTIDX","exch_seg":"NFO","tick_size":"20.000000","freeze_qty":"901","is_cas_enabled":false}""";

    static String json(String... rows) {
        return "[\n" + String.join(",\n", rows) + "\n]";
    }

    private static List<AngelOneScripMasterParser.Entry> parse(List<AngelOneScripMasterParser.Entry> sink, String... rows) {
        AngelOneScripMasterParser.parse(new ByteArrayInputStream(json(rows).getBytes(StandardCharsets.UTF_8)), sink::add);
        return sink;
    }

    @Test
    void parsesEquityWithPaiseTickSize() {
        AngelOneScripMasterParser.Entry entry = parse(new ArrayList<>(), EQUITY).getFirst();

        assertEquals(new AngelOneInstrumentKey(AngelOneExchangeType.NSE_CM, 2885), entry.key());
        CanonicalInstrumentAttributes a = entry.attributes();
        assertEquals(InstrumentClass.EQUITY, a.instrumentClass());
        assertEquals("RELIANCE", a.underlying());
        assertEquals("RELIANCE-EQ", a.tradingSymbol());
        assertEquals("NSE", a.exchange());
        assertEquals("NSE_CM", a.segment());
        assertEquals(1, a.lotSize());
        assertEquals(0, new BigDecimal("0.10").compareTo(a.tickSize()));
        assertNull(a.expiryDate());
        assertNull(a.strikePrice());
        assertNull(a.optionType());
    }

    @Test
    void parsesIndexOptionWithStrikeInPaiseExpiryAndOptionTypeFromSymbol() {
        CanonicalInstrumentAttributes a = parse(new ArrayList<>(), OPTION).getFirst().attributes();

        assertEquals(InstrumentClass.OPTION, a.instrumentClass());
        assertEquals("NIFTYNXT50", a.underlying());
        assertEquals(LocalDate.of(2026, 11, 23), a.expiryDate());
        assertEquals(LocalDate.of(2026, 11, 23), a.contractValidTo());
        assertEquals(0, new BigDecimal("62400").compareTo(a.strikePrice()));
        assertEquals(OptionType.PE, a.optionType());
        assertEquals(25, a.lotSize());
        assertEquals(0, new BigDecimal("0.05").compareTo(a.tickSize()));
        assertEquals("NSE_FO", a.segment());
    }

    @Test
    void parsesFutureWithoutStrikeOrOptionType() {
        AngelOneScripMasterParser.Entry entry = parse(new ArrayList<>(), FUTURE).getFirst();

        assertEquals((2L << 32) | 54746L, entry.key().compositeToken());
        assertEquals(InstrumentClass.FUTURE, entry.attributes().instrumentClass());
        assertEquals(LocalDate.of(2027, 1, 25), entry.attributes().expiryDate());
        assertNull(entry.attributes().strikePrice());
        assertNull(entry.attributes().optionType());
        assertEquals(0, new BigDecimal("0.20").compareTo(entry.attributes().tickSize()));
    }

    @Test
    void currencyDerivativesUseTenMillionthRupeeScale() {
        AngelOneScripMasterParser.Entry entry = parse(new ArrayList<>(), CURRENCY_OPTION).getFirst();

        assertEquals(AngelOneExchangeType.CDE_FO, entry.key().exchangeType());
        assertEquals(0, new BigDecimal("119.25").compareTo(entry.attributes().strikePrice()));
        assertEquals(0, new BigDecimal("0.0025").compareTo(entry.attributes().tickSize()));
        assertEquals(OptionType.CE, entry.attributes().optionType());
        assertEquals("NSE", entry.attributes().exchange());
    }

    @Test
    void commodityOptionsOnMcxAreSupported() {
        AngelOneScripMasterParser.Entry entry = parse(new ArrayList<>(), MCX_OPTION).getFirst();

        assertEquals(AngelOneExchangeType.MCX_FO, entry.key().exchangeType());
        assertEquals("MCX", entry.attributes().exchange());
        assertEquals(0, new BigDecimal("283000").compareTo(entry.attributes().strikePrice()));
        assertEquals(0, new BigDecimal("0.5").compareTo(entry.attributes().tickSize()));
    }

    @Test
    void indexRowsHaveNullTickSoCanonicalValidationMarksThemInvalid() {
        AngelOneScripMasterParser.Entry entry = parse(new ArrayList<>(), INDEX).getFirst();

        assertEquals(InstrumentClass.INDEX, entry.attributes().instrumentClass());
        assertNull(entry.attributes().tickSize());
        assertEquals("Nifty 50", entry.attributes().tradingSymbol());
    }

    @Test
    void statsCountUnsupportedAndMalformedRows() {
        List<AngelOneScripMasterParser.Entry> entries = new ArrayList<>();
        AngelOneScripMasterParser.Stats stats = AngelOneScripMasterParser.parse(new ByteArrayInputStream(
                json(EQUITY, NCO_UNSUPPORTED, NCDEX_NON_NUMERIC, UNDERLYING_UNSUPPORTED, MALFORMED_EXPIRY, "42")
                        .getBytes(StandardCharsets.UTF_8)), entries::add);

        assertEquals(new AngelOneScripMasterParser.Stats(6, 1, 3, 2), stats);
        assertEquals(1, entries.size());
    }

    @Test
    void rejectsNonArrayDocuments() {
        assertThrows(IllegalArgumentException.class, () -> AngelOneScripMasterParser.parse(
                new ByteArrayInputStream("{\"token\":\"1\"}".getBytes(StandardCharsets.UTF_8)), e -> { }));
    }

    @Test
    void helperMappings() {
        assertTrue(AngelOneScripMasterParser.instrumentClass(AngelOneExchangeType.NSE_FO, "").isEmpty());
        assertEquals(InstrumentClass.EQUITY,
                AngelOneScripMasterParser.instrumentClass(AngelOneExchangeType.BSE_CM, "").orElseThrow());
        assertTrue(AngelOneScripMasterParser.instrumentClass(AngelOneExchangeType.MCX_FO, "COMDTY").isEmpty());
        assertEquals(LocalDate.of(2026, 12, 4), AngelOneScripMasterParser.parseExpiry("04DEC2026"));
        assertNull(AngelOneScripMasterParser.optionTypeFromSymbol("NIFTY26JANFUT"));
        assertNull(AngelOneScripMasterParser.scaled("-1.000000", AngelOneExchangeType.NSE_FO));
    }
}
