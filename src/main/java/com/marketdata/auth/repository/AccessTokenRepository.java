package com.marketdata.auth.repository;

import com.marketdata.auth.model.AuthSession;
import com.marketdata.auth.model.AuthStatus;

import java.util.Optional;
import java.util.UUID;

public interface AccessTokenRepository {
    void save(AuthSession session);
    Optional<AuthSession> findActiveSession(String provider);
    void deactivateAll(String provider);
    void updateStatus(UUID id, AuthStatus status);
}