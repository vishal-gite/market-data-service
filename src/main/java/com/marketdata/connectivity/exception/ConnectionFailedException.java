package com.marketdata.connectivity.exception;

public class ConnectionFailedException extends ConnectivityException {
    public ConnectionFailedException(String message) {
        super(message);
    }

    public ConnectionFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}