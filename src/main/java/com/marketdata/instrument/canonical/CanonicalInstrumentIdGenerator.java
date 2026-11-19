package com.marketdata.instrument.canonical;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Deterministically derives a {@code canonicalInstrumentId} from an instrument's
 * defining attributes via {@link UUID#nameUUIDFromBytes}. This makes canonical-id
 * creation idempotent: registering the same logical instrument twice (even from
 * two different providers, or the same provider re-synced) always yields the
 * same UUID, so the service can simply "upsert on id" rather than needing a
 * lookup-then-insert transaction to avoid racing duplicate creations.
 */
public final class CanonicalInstrumentIdGenerator {

    private CanonicalInstrumentIdGenerator() {
    }

    public static UUID generate(CanonicalInstrumentAttributes attributes) {
        String identityKey = attributes.identityKey();
        return UUID.nameUUIDFromBytes(identityKey.getBytes(StandardCharsets.UTF_8));
    }
}
