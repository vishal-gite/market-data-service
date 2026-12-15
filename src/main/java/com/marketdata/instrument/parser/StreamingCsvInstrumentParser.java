package com.marketdata.instrument.parser;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Component
public class StreamingCsvInstrumentParser implements InstrumentParser {

    private static final Logger log = LoggerFactory.getLogger(StreamingCsvInstrumentParser.class);
    private static final DateTimeFormatter KITE_DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private static BigDecimal optionTypeStrike(BigDecimal strike, OptionType optionType) {
        // Kite uses both blank and zero for the inapplicable strike on futures.
        return optionType == null && strike != null && strike.signum() == 0 ? null : strike;
    }

    @Override
    public ParsedMasterResult parse(InputStream inputStream, UUID versionId) {
        long startNanos = System.nanoTime();
        List<Instrument> instruments = new ArrayList<>(130000);
        List<DerivativeContract> derivatives = new ArrayList<>(90000);

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8), 32768)) {
            String headerLine = reader.readLine();
            if (headerLine == null || !headerLine.contains("instrument_token")) {
                throw new MasterDownloadFailedException("Invalid CSV: missing expected instrument_token header");
            }

            String line;
            int lineNumber = 1;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                if (line.isBlank()) continue;

                // Fast CSV split without regular expression overhead
                String[] tokens = splitCsvLine(line);
                if (tokens.length < 12) {
                    log.warn("Skipping corrupt line {}: expected >= 12 columns, got {}", lineNumber, tokens.length);
                    continue;
                }

                try {
                    long instrumentToken = Long.parseLong(tokens[0]);
                    long exchangeToken = Long.parseLong(tokens[1]);
                    String tradingSymbol = tokens[2].trim();
                    String name = tokens[3].trim();
                    BigDecimal lastPrice = parseBigDecimal(tokens[4], BigDecimal.ZERO);
                    String expiryStr = tokens[5].trim();
                    BigDecimal strikePrice = parseBigDecimal(tokens[6], null);
                    BigDecimal tickSize = parseBigDecimal(tokens[7], new BigDecimal("0.05"));
                    int lotSize = parseInt(tokens[8], 1);
                    String segment = tokens[10].trim();
                    InstrumentType instrumentType = "INDICES".equalsIgnoreCase(segment)
                            ? InstrumentType.INDEX
                            : InstrumentType.fromKiteType(tokens[9]);
                    String exchange = tokens[11].trim();

                    Instrument instrument = new Instrument(
                            instrumentToken,
                            versionId,
                            exchangeToken,
                            tradingSymbol,
                            name,
                            lastPrice,
                            tickSize,
                            lotSize,
                            instrumentType,
                            segment,
                            exchange,
                            true
                    );
                    instruments.add(instrument);

                    // If contract belongs to FNO / Derivatives segment
                    if (isDerivativeSegment(segment, instrumentType)) {
                        LocalDate expiryDate = expiryStr.isEmpty() ? null : LocalDate.parse(expiryStr, KITE_DATE_FORMATTER);
                        if (expiryDate != null) {
                            OptionType optType = (instrumentType == InstrumentType.CE || instrumentType == InstrumentType.PE)
                                    ? OptionType.fromString(tokens[9])
                                    : null;

                            String contractType = (optType != null) ? "OPTIONS" : "FUTURES";

                            DerivativeContract contract = new DerivativeContract(
                                    instrumentToken,
                                    versionId,
                                    name.isEmpty() ? extractUnderlyingFromSymbol(tradingSymbol) : name,
                                    expiryDate,
                                    optionTypeStrike(strikePrice, optType),
                                    optType,
                                    lotSize,
                                    tickSize,
                                    contractType,
                                    tradingSymbol,
                                    exchange
                            );
                            derivatives.add(contract);
                        }
                    }
                } catch (Exception e) {
                    log.warn("Failed to parse row {} ('{}'): {}", lineNumber, tokens[2], e.getMessage());
                }
            }

            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
            log.info("CSV Parsing completed in {}ms: Total Instruments={}, Derivatives={}",
                    elapsedMs, instruments.size(), derivatives.size());

            return new ParsedMasterResult(instruments, derivatives, instruments.size());

        } catch (Exception e) {
            log.error("Fatal failure reading instrument CSV stream", e);
            throw new MasterDownloadFailedException("Failed reading streaming instrument CSV: " + e.getMessage(), e);
        }
    }

    private boolean isDerivativeSegment(String segment, InstrumentType type) {
        return "NFO-FUT".equalsIgnoreCase(segment) ||
                "NFO-OPT".equalsIgnoreCase(segment) ||
                "BFO-FUT".equalsIgnoreCase(segment) ||
                "BFO-OPT".equalsIgnoreCase(segment) ||
                "MCX-FUT".equalsIgnoreCase(segment) ||
                "MCX-OPT".equalsIgnoreCase(segment) ||
                type == InstrumentType.FUT ||
                type == InstrumentType.CE ||
                type == InstrumentType.PE;
    }

    private String extractUnderlyingFromSymbol(String symbol) {
        // e.g. NIFTY26NOV24500CE -> NIFTY
        int idx = 0;
        while (idx < symbol.length() && !Character.isDigit(symbol.charAt(idx))) {
            idx++;
        }
        return idx > 0 ? symbol.substring(0, idx) : symbol;
    }

    private BigDecimal parseBigDecimal(String raw, BigDecimal defaultVal) {
        if (raw == null || raw.isBlank()) return defaultVal;
        try {
            return new BigDecimal(raw.trim());
        } catch (NumberFormatException e) {
            return defaultVal;
        }
    }

    private int parseInt(String raw, int defaultVal) {
        if (raw == null || raw.isBlank()) return defaultVal;
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return defaultVal;
        }
    }

    private String[] splitCsvLine(String line) {
        List<String> list = new ArrayList<>(14);
        int start = 0;
        boolean inQuotes = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '\"') {
                inQuotes = !inQuotes;
            } else if (c == ',' && !inQuotes) {
                list.add(stripQuotes(line.substring(start, i)));
                start = i + 1;
            }
        }
        list.add(stripQuotes(line.substring(start)));
        return list.toArray(new String[0]);
    }

    private String stripQuotes(String s) {
        String trimmed = s.trim();
        if (trimmed.length() >= 2 && trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed.substring(1, trimmed.length() - 1);
        }
        return trimmed;
    }
}