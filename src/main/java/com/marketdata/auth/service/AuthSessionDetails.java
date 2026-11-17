package com.marketdata.auth.service;

import com.marketdata.auth.model.AuthStatus;

import java.time.Instant;

public record AuthSessionDetails(
        AuthStatus status,
        String userId,
        Instant expiresAt
) {}
