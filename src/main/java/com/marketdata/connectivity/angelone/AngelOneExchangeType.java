package com.marketdata.connectivity.angelone;

import java.util.Locale;
import java.util.Optional;

/**
 * Angel One SmartAPI WebSocket Streaming 2.0 {@code exchangeType} values.
 *
 * <p>Codes 1-5 are listed in the official "WebSocket Streaming 2.0" docs
 * (https://smartapi.angelbroking.com/docs/WebSocket2). {@code NCX_FO} (7) and
 * {@code CDE_FO} (13) come only from Angel One's official Python SDK
 * ({@code angel-one/smartapi-python}, {@code SmartApi/smartWebSocketV2.py}). The code
 * appears in byte 1 of every binary response packet and in the subscribe JSON.</p>
 *
 * <p>{@link #scripMasterSegment()} is the {@code exch_seg} value used by the public
 * instrument master ({@code OpenAPIScripMaster.json}); {@link #canonicalExchange()} is the
 * exchange name used for canonical instrument mapping.</p>
 */
public enum AngelOneExchangeType {
    NSE_CM(1, "NSE", "NSE"),
    NSE_FO(2, "NFO", "NSE"),
    BSE_CM(3, "BSE", "BSE"),
    BSE_FO(4, "BFO", "BSE"),
    MCX_FO(5, "MCX", "MCX"),
    NCX_FO(7, "NCDEX", "NCDEX"),
    CDE_FO(13, "CDS", "NSE");

    private final int code;
    private final String scripMasterSegment;
    private final String canonicalExchange;

    AngelOneExchangeType(int code, String scripMasterSegment, String canonicalExchange) {
        this.code = code;
        this.scripMasterSegment = scripMasterSegment;
        this.canonicalExchange = canonicalExchange;
    }

    public int code() {
        return code;
    }

    public String scripMasterSegment() {
        return scripMasterSegment;
    }

    public String canonicalExchange() {
        return canonicalExchange;
    }

    /** Currency derivatives quote prices in 1e-7 rupee (official docs); everything else in paise. */
    public boolean isCurrency() {
        return this == CDE_FO;
    }

    public static Optional<AngelOneExchangeType> fromCode(int code) {
        for (AngelOneExchangeType type : values()) {
            if (type.code == code) {
                return Optional.of(type);
            }
        }
        return Optional.empty();
    }

    public static Optional<AngelOneExchangeType> fromScripMasterSegment(String exchSeg) {
        if (exchSeg == null) {
            return Optional.empty();
        }
        String normalized = exchSeg.trim().toUpperCase(Locale.ROOT);
        for (AngelOneExchangeType type : values()) {
            if (type.scripMasterSegment.equals(normalized)) {
                return Optional.of(type);
            }
        }
        return Optional.empty();
    }
}
