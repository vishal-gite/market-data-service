package com.marketdata.instrument.canonical;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Persistence port for canonical instruments. */
public interface CanonicalInstrumentRepository {

    /**
     * Inserts the instrument if {@code canonicalInstrumentId} is not yet known,
     * otherwise does nothing (canonical ids are generated deterministically, so a
     * repeat registration of the same logical instrument is an idempotent no-op,
     * never a duplicate-key error).
     *
     * @return {@code true} if a new row was inserted.
     */
    boolean upsertIfAbsent(CanonicalInstrument instrument);

    Optional<CanonicalInstrument> findById(UUID canonicalInstrumentId);

    List<CanonicalInstrument> findAll();
}
