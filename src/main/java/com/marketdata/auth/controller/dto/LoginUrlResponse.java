package com.marketdata.auth.controller.dto;

public record LoginUrlResponse(
        String loginUrl,
        String message
) {}