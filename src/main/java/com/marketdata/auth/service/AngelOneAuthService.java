package com.marketdata.auth.service;

import java.util.Optional;

/**
 * Session management for the Angel One SmartAPI live feed.
 *
 * <p>Unlike Kite (OAuth redirect + request-token exchange) and Dhan (static, manually
 * generated token), Angel One issues a session from a documented login API
 * (https://smartapi.angelbroking.com/docs/User):
 * {@code POST /rest/auth/angelbroking/user/v1/loginByPassword} with
 * {@code {clientcode, password (trading PIN), totp}} and the {@code X-PrivateKey} (API key)
 * header returns {@code jwtToken}, {@code refreshToken} and {@code feedToken}. The session
 * "remains active until 12 midnight"; {@code POST /rest/auth/angelbroking/jwt/v1/generateTokens}
 * with the refresh token re-issues tokens without re-login. The TOTP is generated locally from
 * the configured base32 secret.</p>
 */
public interface AngelOneAuthService {

    /** True when api-key, client-code, PIN and a base32 TOTP secret are configured and well-formed. */
    boolean hasConfiguredCredentials();

    /** The current in-memory session if one exists and has not expired. Never performs I/O. */
    Optional<AngelOneSession> currentSession();

    /**
     * Returns a usable session, logging in if there is none or it has expired. Returns empty
     * (without contacting Angel One) if credentials are not configured, or while a cooldown
     * after a rejected login is in effect.
     */
    Optional<AngelOneSession> getOrCreateSession();

    /** Performs {@code loginByPassword} and replaces the current session. */
    AngelOneSession login();

    /**
     * Calls {@code generateTokens} with the current refresh token and replaces the session.
     *
     * @throws AngelOneAuthException if there is no session or Angel One rejects the refresh
     */
    AngelOneSession refresh();

    /** Discards the in-memory session (e.g. after a 401 WebSocket handshake), forcing a new login. */
    void invalidateSession();

    /** The configured API key (sent as {@code X-PrivateKey} / {@code x-api-key}). */
    String apiKey();

    /** The configured client code (sent as {@code x-client-code}). */
    String clientCode();

    /**
     * True once Angel One itself rejected a login (a well-formed {@code status:false} / non-200
     * reply, as opposed to a network failure). Repeated wrong PIN/TOTP attempts can lock the
     * Angel One account, so no further logins are attempted until the process is restarted
     * with corrected configuration.
     */
    boolean credentialsRejected();

    /** The last login/refresh error code returned by Angel One (e.g. {@code AB1050}), or empty. */
    Optional<String> lastErrorCode();

    class AngelOneAuthException extends RuntimeException {
        private final String errorCode;

        public AngelOneAuthException(String message, String errorCode) {
            super(message);
            this.errorCode = errorCode;
        }

        public AngelOneAuthException(String message, Throwable cause) {
            super(message, cause);
            this.errorCode = "";
        }

        public String errorCode() {
            return errorCode;
        }
    }
}
