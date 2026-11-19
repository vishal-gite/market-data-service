package com.marketdata.instrument.canonical;

import java.util.Objects;

/**
 * Request to register (or re-affirm) that {@code providerInstrumentId} on
 * {@code provider} identifies the instrument described by {@code attributes}.
 */
public record MappingRegistrationRequest(
        ProviderName provider,
        String providerInstrumentId,
        CanonicalInstrumentAttributes attributes,
        MappingSource mappingSource
) {
    public MappingRegistrationRequest {
        Objects.requireNonNull(provider, "provider cannot be null");
        Objects.requireNonNull(providerInstrumentId, "providerInstrumentId cannot be null");
        Objects.requireNonNull(attributes, "attributes cannot be null");
        Objects.requireNonNull(mappingSource, "mappingSource cannot be null");
    }
}
