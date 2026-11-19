package com.marketdata.connectivity.dhan;

import java.util.Objects;

/**
 * Identity of one Dhan live-feed instrument: {@code (ExchangeSegment, SecurityId)}.
 *
 * <p>Dhan security ids are only unique within an exchange segment (the live scrip master
 * reuses ~19.8k ids across segments), so the single {@code long} provider instrument
 * token used for canonical mapping and by the Rust data plane is the composite
 * {@code (segmentCode << 32) | securityId}. This MUST stay bit-identical to
 * {@code dhan_decoder::composite_instrument_token} in {@code rust/dhan-decoder}.</p>
 */
public record DhanInstrumentKey(DhanExchangeSegment segment, long securityId) {

    private static final long MAX_SECURITY_ID = 0xFFFF_FFFFL;

    public DhanInstrumentKey {
        Objects.requireNonNull(segment, "segment");
        if (securityId < 0 || securityId > MAX_SECURITY_ID) {
            throw new IllegalArgumentException("Dhan securityId must fit an unsigned 32-bit value: " + securityId);
        }
    }

    public long compositeToken() {
        return ((long) segment.code() << 32) | securityId;
    }

    public static DhanInstrumentKey fromCompositeToken(long compositeToken) {
        int segmentCode = (int) (compositeToken >>> 32);
        DhanExchangeSegment segment = DhanExchangeSegment.fromCode(segmentCode)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Composite token " + compositeToken + " has unknown Dhan segment code " + segmentCode));
        return new DhanInstrumentKey(segment, compositeToken & MAX_SECURITY_ID);
    }

    /** The exact string Dhan expects in the {@code SecurityId} JSON field. */
    public String securityIdString() {
        return Long.toString(securityId);
    }
}
