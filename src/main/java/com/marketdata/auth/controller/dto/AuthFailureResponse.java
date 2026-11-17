package com.marketdata.auth.controller.dto;

public record AuthFailureResponse(
        String error,
        String message,
        String errorType,
        Integer upstreamStatus
) {}
