package com.marketdata.historical.controller.exception;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.BAD_REQUEST)
public class InvalidHistoricalRequestException extends RuntimeException {
    public InvalidHistoricalRequestException(String message) {
        super(message);
    }
}
