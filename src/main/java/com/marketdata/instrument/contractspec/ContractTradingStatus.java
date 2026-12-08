package com.marketdata.instrument.contractspec;

/** Observed trading status of a contract specification version (Task 2.8). */
public enum ContractTradingStatus {
    ACTIVE,
    SUSPENDED,
    DELISTED,
    /** The source did not distinguish trading status explicitly; never fabricated as ACTIVE. */
    UNKNOWN
}
