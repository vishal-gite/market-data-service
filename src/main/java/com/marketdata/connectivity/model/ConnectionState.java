package com.marketdata.connectivity.model;

public enum ConnectionState {
    DISCONNECTED(false, false),
    CONNECTING(false, false),
    CONNECTED(true, true),
    RECONNECTING(false, false),
    SUSPENDED(false, false),
    FAILED(false, false);

    private final boolean isAlive;
    private final boolean canTransmit;

    ConnectionState(boolean isAlive, boolean canTransmit) {
        this.isAlive = isAlive;
        this.canTransmit = canTransmit;
    }

    public boolean isAlive() {
        return isAlive;
    }

    public boolean canTransmit() {
        return canTransmit;
    }
}