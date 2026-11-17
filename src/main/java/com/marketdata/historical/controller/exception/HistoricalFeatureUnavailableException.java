package com.marketdata.historical.controller.exception;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
public class HistoricalFeatureUnavailableException extends RuntimeException {
    public HistoricalFeatureUnavailableException(String message) {
        super(message);
    }
}
