package com.marketdata.common.exceptions;

public class ConfigurationException extends MarketDataBaseException {
    public ConfigurationException(String message) {
        super(message, false);
    }
}