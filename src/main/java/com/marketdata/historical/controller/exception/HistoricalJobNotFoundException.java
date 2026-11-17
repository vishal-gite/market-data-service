package com.marketdata.historical.controller.exception;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.NOT_FOUND)
public class HistoricalJobNotFoundException extends RuntimeException {
    public HistoricalJobNotFoundException(String message) {
        super(message);
    }
}
