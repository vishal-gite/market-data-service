package com.marketdata.subscription.controller.exception;

public class InvalidSubscriptionTargetException extends RuntimeException {
    public InvalidSubscriptionTargetException(String message) {
        super(message);
    }
}