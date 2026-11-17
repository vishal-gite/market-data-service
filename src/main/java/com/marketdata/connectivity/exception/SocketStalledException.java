package com.marketdata.connectivity.exception;

public class SocketStalledException extends ConnectivityException {
    public SocketStalledException(String message) {
        super(message);
    }
}