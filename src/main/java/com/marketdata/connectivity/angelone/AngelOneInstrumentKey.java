package com.marketdata.connectivity.angelone;

import java.util.Objects;

/**
 * Identity of one Angel One live-feed instrument: {@code (exchangeType, token)}.
 *
 * <p>Angel One tokens are only unique within an exchange type (the live
 * {@code OpenAPIScripMaster.json} reuses ~13.9k token strings across segments), so the single
 * {@code long} provider instrument token used for canonical mapping and by the Rust data plane
 * is the composite {@code (exchangeTypeCode << 32) | token}. This MUST stay bit-identical to
 * {@code angel_decoder::composite_instrument_token} in {@code rust/angel-decoder}. Only
 * pure-digit tokens that fit an unsigned 32-bit value are representable (all tokens in the
 * live master except ~2k alphanumeric NCDEX rows, which are therefore not supported).</p>
 */
public record AngelOneInstrumentKey(AngelOneExchangeType exchangeType, long token) {

    private static final long MAX_TOKEN = 0xFFFF_FFFFL;

    public AngelOneInstrumentKey {
        Objects.requireNonNull(exchangeType, "exchangeType");
        if (token < 0 || token > MAX_TOKEN) {
            throw new IllegalArgumentException("Angel One token must fit an unsigned 32-bit value: " + token);
        }
    }

    public long compositeToken() {
        return ((long) exchangeType.code() << 32) | token;
    }

    public static AngelOneInstrumentKey fromCompositeToken(long compositeToken) {
        int code = (int) (compositeToken >>> 32);
        AngelOneExchangeType type = AngelOneExchangeType.fromCode(code)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Composite token " + compositeToken + " has unknown Angel One exchange type " + code));
        return new AngelOneInstrumentKey(type, compositeToken & MAX_TOKEN);
    }

    /**
     * Parses a token string as published by Angel One. Only plain decimal digits without a
     * leading zero (other than "0" itself) are accepted, so the string round-trips exactly
     * through {@link #tokenString()}.
     */
    public static AngelOneInstrumentKey parse(AngelOneExchangeType exchangeType, String token) {
        if (token == null || token.isEmpty() || token.length() > 10
                || !token.chars().allMatch(c -> c >= '0' && c <= '9')
                || (token.length() > 1 && token.charAt(0) == '0')) {
            throw new IllegalArgumentException("Not a numeric Angel One token: " + token);
        }
        return new AngelOneInstrumentKey(exchangeType, Long.parseLong(token));
    }

    /** The exact string Angel One expects in the subscribe {@code tokens} array. */
    public String tokenString() {
        return Long.toString(token);
    }
}
