package com.marketdata.instrument.canonical;

/** How a {@link ProviderInstrumentMapping} row came to exist. */
public enum MappingSource {
    /** Produced by an automated sync against a provider's published instrument master. */
    INSTRUMENT_MASTER_SYNC,
    /** Hand-entered/overridden by an operator (e.g. to correct a provider data error). */
    MANUAL_OVERRIDE,
    /** Resolved directly against a provider's live API (not its bulk instrument master). */
    PROVIDER_API
}
