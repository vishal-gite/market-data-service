package com.marketdata.instrument.canonical;

/**
 * Published by {@link CanonicalInstrumentMappingServiceImpl} whenever a mapping
 * registration produces a new {@code mapping_sync_log} entry (i.e. a real change,
 * not an idempotent duplicate). Listened to by
 * {@code com.marketdata.rustsidecar.mapping.RustMappingSyncService} to push an
 * incremental delta to the Rust sidecar — kept as a Spring application event
 * (rather than a direct method call) specifically so this package never needs to
 * depend on the {@code rustsidecar} package, avoiding a dependency cycle.
 */
public record MappingChangedEvent(long syncVersion, MappingRegistrationResult result) {
}
