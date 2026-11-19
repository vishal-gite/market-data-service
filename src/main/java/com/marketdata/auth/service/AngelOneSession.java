package com.marketdata.auth.service;

import java.time.Instant;
import java.util.Objects;

/**
 * An Angel One SmartAPI session as returned by {@code loginByPassword} / {@code generateTokens}.
 * Held in memory only; never persisted or logged.
 *
 * @param jwtToken     raw JWT (without any {@code "Bearer "} prefix)
 * @param refreshToken token accepted by {@code generateTokens}
 * @param feedToken    token sent as the {@code x-feed-token} WebSocket header
 * @param obtainedAt   when the session was issued
 * @param expiresAt    official docs: "the session remains active until 12 midnight" (IST)
 */
public record AngelOneSession(String jwtToken, String refreshToken, String feedToken,
                              Instant obtainedAt, Instant expiresAt) {

    public AngelOneSession {
        Objects.requireNonNull(jwtToken, "jwtToken");
        Objects.requireNonNull(refreshToken, "refreshToken");
        Objects.requireNonNull(feedToken, "feedToken");
        Objects.requireNonNull(obtainedAt, "obtainedAt");
        Objects.requireNonNull(expiresAt, "expiresAt");
    }

    public boolean isUsableAt(Instant now) {
        return now.isBefore(expiresAt);
    }

    @Override
    public String toString() {
        return "AngelOneSession[obtainedAt=" + obtainedAt + ", expiresAt=" + expiresAt + ", tokens=<redacted>]";
    }
}
