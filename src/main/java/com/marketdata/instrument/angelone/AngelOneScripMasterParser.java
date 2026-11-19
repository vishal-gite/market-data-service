package com.marketdata.instrument.angelone;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.angelone.AngelOneExchangeType;
import com.marketdata.connectivity.angelone.AngelOneInstrumentKey;
import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.model.OptionType;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Parses Angel One's public instrument master
 * ({@code https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json})
 * into {@code (AngelOneInstrumentKey, CanonicalInstrumentAttributes)} pairs.
 *
 * <p>The file is a single JSON array of flat objects. Verified against a live download
 * (172,689 rows): every object carries exactly the keys {@code token, symbol, name, expiry,
 * strike, lotsize, instrumenttype, exch_seg, tick_size, freeze_qty, is_cas_enabled}; all
 * values are strings except the boolean {@code is_cas_enabled}. The array is streamed one
 * object at a time because the file is ~40 MB.</p>
 *
 * <p>Observed conventions handled here:</p>
 * <ul>
 *   <li>{@code exch_seg}: NSE, NFO, BSE, BFO, MCX, NCDEX, CDS map to a WebSocket
 *       {@code exchangeType}; {@code NCO} has no documented exchangeType and is skipped.</li>
 *   <li>{@code token}: numeric for every segment except most NCDEX rows (symbol-like strings);
 *       non-numeric tokens cannot be encoded in the shared 64-bit composite token and are
 *       skipped as unsupported.</li>
 *   <li>{@code instrumenttype}: {@code AMXIDX} index; blank on NSE/BSE cash rows (equity);
 *       {@code FUTIDX/FUTSTK/FUTCOM/FUTCUR/FUTIRC/FUTIRT} futures;
 *       {@code OPTIDX/OPTSTK/OPTFUT/OPTCUR/OPTIRC} options. Anything else (COMDTY, UND*,
 *       CDS INDEX rows, ...) is skipped.</li>
 *   <li>{@code strike} and {@code tick_size} are in paise (x100) for all segments except CDS,
 *       which uses 1e-7 rupee (x10^7) - the same scale Angel One uses for currency prices on
 *       the WebSocket. Non-option strikes are {@code -1} or {@code 0}. Index rows carry a tick
 *       of {@code 0}, which leaves the tick size null so the mapping is recorded INVALID.</li>
 *   <li>{@code expiry} is {@code ddMMMyyyy} (e.g. {@code 23NOV2026}) or blank.</li>
 *   <li>The option type is the {@code CE}/{@code PE} suffix of {@code symbol}.</li>
 * </ul>
 */
public final class AngelOneScripMasterParser {

    public record Entry(AngelOneInstrumentKey key, CanonicalInstrumentAttributes attributes) {
    }

    public record Stats(int rows, int parsed, int skippedUnsupported, int skippedMalformed) {
    }

    static final String KEY_TOKEN = "token";
    static final String KEY_SYMBOL = "symbol";
    static final String KEY_NAME = "name";
    static final String KEY_EXPIRY = "expiry";
    static final String KEY_STRIKE = "strike";
    static final String KEY_LOT_SIZE = "lotsize";
    static final String KEY_INSTRUMENT_TYPE = "instrumenttype";
    static final String KEY_EXCH_SEG = "exch_seg";
    static final String KEY_TICK_SIZE = "tick_size";

    private static final BigDecimal PAISE_PER_RUPEE = BigDecimal.valueOf(100);
    private static final BigDecimal CURRENCY_UNITS_PER_RUPEE = BigDecimal.valueOf(10_000_000);

    private static final DateTimeFormatter EXPIRY_FORMAT = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendPattern("ddMMMyyyy")
            .toFormatter(Locale.ENGLISH);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private AngelOneScripMasterParser() {
    }

    public static Stats parse(InputStream input, Consumer<Entry> sink) {
        JsonFactory factory = MAPPER.getFactory();
        try (JsonParser parser = factory.createParser(input)) {
            if (parser.nextToken() != JsonToken.START_ARRAY) {
                throw new IllegalArgumentException("Angel One instrument master is not a JSON array");
            }
            int rows = 0, parsed = 0, unsupported = 0, malformed = 0;
            JsonToken token;
            while ((token = parser.nextToken()) != JsonToken.END_ARRAY) {
                if (token == null) {
                    throw new IllegalArgumentException("Angel One instrument master ended before the array closed");
                }
                rows++;
                if (token != JsonToken.START_OBJECT) {
                    parser.skipChildren();
                    malformed++;
                    continue;
                }
                JsonNode row = MAPPER.readTree(parser);
                RowOutcome outcome = parseRow(row);
                switch (outcome.kind) {
                    case PARSED -> {
                        parsed++;
                        sink.accept(outcome.entry);
                    }
                    case UNSUPPORTED -> unsupported++;
                    case MALFORMED -> malformed++;
                }
            }
            return new Stats(rows, parsed, unsupported, malformed);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed reading Angel One instrument master", e);
        }
    }

    private enum Kind { PARSED, UNSUPPORTED, MALFORMED }

    private record RowOutcome(Kind kind, Entry entry) {
        static final RowOutcome UNSUPPORTED_ROW = new RowOutcome(Kind.UNSUPPORTED, null);
        static final RowOutcome MALFORMED_ROW = new RowOutcome(Kind.MALFORMED, null);
    }

    private static RowOutcome parseRow(JsonNode row) {
        try {
            Optional<AngelOneExchangeType> exchangeType = AngelOneExchangeType.fromScripMasterSegment(text(row, KEY_EXCH_SEG));
            if (exchangeType.isEmpty()) {
                return RowOutcome.UNSUPPORTED_ROW;
            }
            AngelOneExchangeType type = exchangeType.get();
            Optional<InstrumentClass> instrumentClass = instrumentClass(type, text(row, KEY_INSTRUMENT_TYPE));
            if (instrumentClass.isEmpty()) {
                return RowOutcome.UNSUPPORTED_ROW;
            }
            String rawToken = text(row, KEY_TOKEN);
            if (rawToken.isEmpty()) {
                return RowOutcome.MALFORMED_ROW;
            }
            if (!rawToken.chars().allMatch(c -> c >= '0' && c <= '9')) {
                // e.g. NCDEX "BARLEYJPR20NOV2026": not representable as a numeric composite token.
                return RowOutcome.UNSUPPORTED_ROW;
            }
            AngelOneInstrumentKey key = AngelOneInstrumentKey.parse(type, rawToken);
            String tradingSymbol = text(row, KEY_SYMBOL);
            if (tradingSymbol.isEmpty()) {
                return RowOutcome.MALFORMED_ROW;
            }
            InstrumentClass cls = instrumentClass.get();
            boolean derivative = cls == InstrumentClass.FUTURE || cls == InstrumentClass.OPTION;
            LocalDate expiry = derivative ? parseExpiry(text(row, KEY_EXPIRY)) : null;
            BigDecimal strike = cls == InstrumentClass.OPTION ? scaled(text(row, KEY_STRIKE), type) : null;
            OptionType optionType = cls == InstrumentClass.OPTION ? optionTypeFromSymbol(tradingSymbol) : null;
            String name = text(row, KEY_NAME);
            String underlying = name.isEmpty() ? tradingSymbol : name;

            CanonicalInstrumentAttributes attributes = new CanonicalInstrumentAttributes(
                    cls,
                    underlying,
                    expiry,
                    strike,
                    optionType,
                    type.canonicalExchange(),
                    type.name(),
                    parseLotSize(text(row, KEY_LOT_SIZE)),
                    scaled(text(row, KEY_TICK_SIZE), type),
                    tradingSymbol,
                    null,
                    expiry
            );
            return new RowOutcome(Kind.PARSED, new Entry(key, attributes));
        } catch (RuntimeException malformedRow) {
            return RowOutcome.MALFORMED_ROW;
        }
    }

    static Optional<InstrumentClass> instrumentClass(AngelOneExchangeType type, String instrumentType) {
        String value = instrumentType.toUpperCase(Locale.ROOT);
        InstrumentClass cls = switch (value) {
            case "AMXIDX" -> InstrumentClass.INDEX;
            case "" -> type == AngelOneExchangeType.NSE_CM || type == AngelOneExchangeType.BSE_CM
                    ? InstrumentClass.EQUITY : null;
            case "FUTIDX", "FUTSTK", "FUTCOM", "FUTCUR", "FUTIRC", "FUTIRT" -> InstrumentClass.FUTURE;
            case "OPTIDX", "OPTSTK", "OPTFUT", "OPTCUR", "OPTIRC" -> InstrumentClass.OPTION;
            default -> null;
        };
        return Optional.ofNullable(cls);
    }

    static OptionType optionTypeFromSymbol(String symbol) {
        String upper = symbol.toUpperCase(Locale.ROOT);
        if (upper.endsWith("CE")) {
            return OptionType.CE;
        }
        if (upper.endsWith("PE")) {
            return OptionType.PE;
        }
        return null;
    }

    static LocalDate parseExpiry(String raw) {
        if (raw.isEmpty()) {
            return null;
        }
        return LocalDate.parse(raw, EXPIRY_FORMAT);
    }

    /** Converts a strike/tick in Angel One's integer price unit to rupees; non-positive values become null. */
    static BigDecimal scaled(String raw, AngelOneExchangeType type) {
        if (raw.isEmpty()) {
            return null;
        }
        BigDecimal value = new BigDecimal(raw);
        if (value.signum() <= 0) {
            return null;
        }
        BigDecimal divisor = type.isCurrency() ? CURRENCY_UNITS_PER_RUPEE : PAISE_PER_RUPEE;
        return value.divide(divisor).stripTrailingZeros();
    }

    private static int parseLotSize(String raw) {
        if (raw.isEmpty()) {
            return 0;
        }
        return new BigDecimal(raw).intValueExact();
    }

    private static String text(JsonNode row, String key) {
        JsonNode node = row.get(key);
        return node == null || node.isNull() ? "" : node.asText().trim();
    }
}
