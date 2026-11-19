package com.marketdata.instrument.canonical;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;
import java.util.UUID;

/**
 * Canonical, provider-independent instrument identity. Every broker-native
 * identifier (Kite token, Dhan security id, Angel One token, ...) must resolve,
 * through a {@link ProviderInstrumentMapping}, to exactly one row here.
 *
 * <p>{@code canonicalInstrumentId} is generated deterministically from the
 * instrument's defining attributes (see {@link CanonicalInstrumentIdGenerator}),
 * not from any provider token — this is what keeps the identity stable even if a
 * provider changes its own token scheme, and lets repeated registrations of the
 * same logical instrument be idempotent rather than racy inserts.
 *
 * <p>Deliberately, this record only enforces Java null-safety, not financial
 * business invariants (e.g. "OPTION must have a strike price") — those are
 * enforced by {@link CanonicalInstrumentMappingServiceImpl#validate} and by the
 * database's CHECK constraints on {@code canonical_instruments}. This lets the
 * service construct an in-memory representation even for a structurally invalid
 * registration request (so the caller gets a {@link MappingRegistrationResult}
 * to inspect), while only ever persisting a row once it has been confirmed valid
 * — an invalid canonical instrument is therefore never written to the database,
 * so the DB's own CHECK constraints remain an accurate, never-violated invariant
 * for whatever IS actually persisted.
 */
public record CanonicalInstrument(
        UUID canonicalInstrumentId,
        InstrumentClass instrumentClass,
        String underlying,
        LocalDate expiryDate,
        BigDecimal strikePrice,
        com.marketdata.instrument.model.OptionType optionType,
        String exchange,
        String segment,
        int lotSize,
        BigDecimal tickSize,
        String tradingSymbol,
        CanonicalInstrumentStatus status,
        LocalDate contractValidFrom,
        LocalDate contractValidTo,
        Instant createdAt,
        Instant updatedAt
) {
    public CanonicalInstrument {
        Objects.requireNonNull(canonicalInstrumentId, "canonicalInstrumentId cannot be null");
        Objects.requireNonNull(instrumentClass, "instrumentClass cannot be null");
        Objects.requireNonNull(exchange, "exchange cannot be null");
        Objects.requireNonNull(segment, "segment cannot be null");
        Objects.requireNonNull(tradingSymbol, "tradingSymbol cannot be null");
        Objects.requireNonNull(tickSize, "tickSize cannot be null");
        Objects.requireNonNull(status, "status cannot be null");
    }
}

