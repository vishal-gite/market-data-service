package com.marketdata.common.exceptions;

import java.time.Instant;
import java.util.UUID;

public abstract class MarketDataBaseException extends RuntimeException {

    private final UUID errorId;
    private final Instant timestamp;
    private final boolean isTransient;

    protected MarketDataBaseException(String message, boolean isTransient) {
        super(message);
        this.errorId = UUID.randomUUID();
        this.timestamp = Instant.now();
        this.isTransient = isTransient;
    }

    protected MarketDataBaseException(String message, Throwable cause, boolean isTransient) {
        super(message, cause);
        this.errorId = UUID.randomUUID();
        this.timestamp = Instant.now();
        this.isTransient = isTransient;
    }

    public UUID getErrorId() { return errorId; }
    public Instant getTimestamp() { return timestamp; }
    public boolean isTransient() { return isTransient; }
}