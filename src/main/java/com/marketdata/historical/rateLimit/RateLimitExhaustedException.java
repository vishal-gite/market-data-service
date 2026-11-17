package com.marketdata.historical.rateLimit;

public class RateLimitExhaustedException extends RuntimeException {
    public RateLimitExhaustedException(String message) {
        super(message);
    }
}