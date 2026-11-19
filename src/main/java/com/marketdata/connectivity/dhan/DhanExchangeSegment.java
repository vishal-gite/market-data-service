package com.marketdata.connectivity.dhan;

import java.util.Optional;

/**
 * DhanHQ v2 Exchange Segment enum, as documented in the annexure
 * (https://dhanhq.co/docs/v2/annexure/). The string name is used in JSON subscribe
 * requests; the numeric code appears in byte 3 of every binary response header.
 * Code 6 is not documented and therefore not represented.
 */
public enum DhanExchangeSegment {
    IDX_I(0),
    NSE_EQ(1),
    NSE_FNO(2),
    NSE_CURRENCY(3),
    BSE_EQ(4),
    MCX_COMM(5),
    BSE_CURRENCY(7),
    BSE_FNO(8);

    private final int code;

    DhanExchangeSegment(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    /** The exact string Dhan expects in the {@code ExchangeSegment} JSON field. */
    public String wireName() {
        return name();
    }

    public static Optional<DhanExchangeSegment> fromCode(int code) {
        for (DhanExchangeSegment segment : values()) {
            if (segment.code == code) {
                return Optional.of(segment);
            }
        }
        return Optional.empty();
    }

    public static Optional<DhanExchangeSegment> fromWireName(String name) {
        if (name == null) {
            return Optional.empty();
        }
        for (DhanExchangeSegment segment : values()) {
            if (segment.name().equalsIgnoreCase(name.trim())) {
                return Optional.of(segment);
            }
        }
        return Optional.empty();
    }
}
