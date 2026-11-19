package com.marketdata.auth.service;

import java.util.Optional;

/**
 * Dhan credential access for the DhanHQ v2 Live Market Feed.
 *
 * <p>Unlike Kite ({@link KiteAuthService}: login URL, request-token callback, token
 * exchange, encrypted persistence, daily expiry), Dhan has no OAuth/redirect flow: the
 * access token is generated manually in the Dhan web console and supplied, together with
 * the Dhan client id, as static configuration ({@code marketdata.provider.dhan.access-token}
 * / {@code client-id}). This is the same static token {@code DhanHistoricalClient} already
 * sends as its {@code access-token} header. This service therefore only validates and
 * exposes that configuration, and remembers when Dhan itself rejected it.</p>
 */
public interface DhanAuthService {

    /** The configured static access token, if present and well-formed and not rejected by Dhan. */
    Optional<String> getAccessToken();

    /** The configured Dhan client id, if present and well-formed. */
    Optional<String> getClientId();

    /** True when both credentials are configured, well-formed, and not rejected by Dhan. */
    boolean hasUsableCredentials();

    /**
     * Records that Dhan disconnected the feed with an authentication-class reason
     * (806-810). A static token cannot refresh itself, so it stays rejected until the
     * process is restarted with corrected configuration.
     */
    void markCredentialsRejected(int reasonCode);

    /** The Dhan Feed Disconnect reason code that rejected the credentials, or 0. */
    int rejectionReasonCode();
}
