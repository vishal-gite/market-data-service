package com.marketdata.auth.controller.exception;

public class InvalidChecksumException extends AuthException {
    public InvalidChecksumException(String message) {
        super(message);
    }
}