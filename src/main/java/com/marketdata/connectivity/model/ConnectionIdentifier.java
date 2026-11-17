package com.marketdata.connectivity.model;

import java.util.Objects;

public record ConnectionIdentifier(String value) {
    public ConnectionIdentifier {
        Objects.requireNonNull(value, "ConnectionIdentifier value cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException("ConnectionIdentifier cannot be blank");
        }
    }

    public static ConnectionIdentifier of(String id) {
        return new ConnectionIdentifier(id);
    }

    public static ConnectionIdentifier primary() {
        return new ConnectionIdentifier("WS_CONN_0");
    }

    @Override
    public String toString() {
        return value;
    }
}