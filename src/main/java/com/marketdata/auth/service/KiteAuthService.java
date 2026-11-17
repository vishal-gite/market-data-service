package com.marketdata.auth.service;

import com.marketdata.auth.model.AuthSession;
import com.marketdata.auth.model.AuthStatus;

import java.util.Optional;

public interface KiteAuthService {
    String generateLoginUrl();
    AuthSession processCallback(String requestToken, String status, String action);
    Optional<String> getValidDecryptedAccessToken();
    AuthSessionDetails getCurrentSessionDetails();
    AuthStatus validateCurrentSession();
    void revokeSession();
}