package com.marketdata.auth.model;

import java.time.Instant;
import java.util.UUID;

public record AuthSession(
        UUID id,
        String provider,
        String apiKey,
        String encryptedAccessToken,
        String encryptedPublicToken,
        String userId,
        String userName,
        Instant createdAt,
        Instant expiresAt,
        AuthStatus status,
        boolean isActive
) {
    public static AuthSession createNew(
            String provider,
            String apiKey,
            String encryptedAccessToken,
            String encryptedPublicToken,
            String userId,
            String userName,
            Instant expiresAt
    ) {
        return new AuthSession(
                UUID.randomUUID(),
                provider,
                apiKey,
                encryptedAccessToken,
                encryptedPublicToken,
                userId,
                userName,
                Instant.now(),
                expiresAt,
                AuthStatus.ACTIVE,
                true
        );
    }

    public boolean isExpired(Instant now) {
        return now.isAfter(expiresAt) || status != AuthStatus.ACTIVE;
    }
}