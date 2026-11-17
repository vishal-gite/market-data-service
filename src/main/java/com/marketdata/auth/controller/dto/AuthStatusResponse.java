package com.marketdata.auth.controller.dto;

import com.marketdata.auth.model.AuthStatus;
import java.time.Instant;

public record AuthStatusResponse(
        String provider,
        AuthStatus status,
        String userId,
        Instant expiresAt,
        boolean isHealthy
) {}