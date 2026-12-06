package com.marketdata.historical.dhan.rollingoption;

/**
 * The selectable output fields for Dhan's {@code /charts/rollingoption} "expired options data"
 * endpoint, exactly matching the {@code valid_fields} list enumerated by the official
 * {@code dhanhq} Python SDK (dhan-oss/DhanHQ-py, {@code src/dhanhq/_historical_data.py}
 * {@code expired_options_data()}, fetched during the provider-doc verification audit) --
 * verified against the real client library, not guessed.
 */
public enum RollingOptionDataField {
    OPEN("open"),
    HIGH("high"),
    LOW("low"),
    CLOSE("close"),
    IV("iv"),
    VOLUME("volume"),
    STRIKE("strike"),
    OI("oi"),
    SPOT("spot");

    private final String wireName;

    RollingOptionDataField(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }
}
