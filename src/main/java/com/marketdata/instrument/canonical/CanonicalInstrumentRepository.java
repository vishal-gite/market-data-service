package com.marketdata.instrument.canonical;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Persistence port for canonical instruments. */
public interface CanonicalInstrumentRepository {

    /**
     * Inserts the instrument if {@code canonicalInstrumentId} is not yet known. If it is
     * already known (canonical ids are generated deterministically, so a repeat registration
     * of the same logical instrument is never a duplicate-key error), the identity-defining
     * fields are left untouched -- they cannot legitimately differ for the same canonical id --
     * but the genuinely mutable operational fields (lot size, tick size, trading symbol,
     * status, contract-valid-to) are refreshed to the latest supplied values. This keeps
     * real-world mid-life changes (e.g. an NSE lot-size revision) from being silently frozen
     * at whatever values were present on first registration (R21).
     *
     * @return {@code true} if a new row was inserted, {@code false} if an existing row was
     *         found (and, if its mutable fields had drifted, refreshed in place).
     */
    boolean upsertIfAbsent(CanonicalInstrument instrument);

    Optional<CanonicalInstrument> findById(UUID canonicalInstrumentId);

    List<CanonicalInstrument> findAll();
}
