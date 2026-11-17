package com.marketdata.auth.provider;

import com.marketdata.auth.controller.exception.AuthException;
import com.marketdata.auth.controller.exception.KiteTokenExchangeException;
import com.marketdata.config.application.ApplicationProperties;
import com.zerodhatech.kiteconnect.KiteConnect;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.Profile;
import com.zerodhatech.models.User;
import org.json.JSONException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class KiteConnectAuthProvider implements KiteAuthProvider {

    private static final Logger log = LoggerFactory.getLogger(KiteConnectAuthProvider.class);

    private final ApplicationProperties properties;

    public KiteConnectAuthProvider(ApplicationProperties properties) {
        this.properties = properties;
    }

    private KiteConnect createClient() {
        return new KiteConnect(properties.provider().kite().apiKey());
    }

    @Override
    public String getLoginUrl() {
        KiteConnect kiteConnect = createClient();
        return kiteConnect.getLoginURL();
    }

    @Override
    public User exchangeToken(String requestToken) {
        try {
            KiteConnect kiteConnect = createClient();
            String apiSecret = properties.provider().kite().apiSecret();
            return kiteConnect.generateSession(requestToken, apiSecret);
        } catch (KiteException e) {
            KiteTokenExchangeException failure = KiteTokenExchangeException.from(
                    e,
                    properties.provider().kite().apiKey(),
                    properties.provider().kite().apiSecret(),
                    requestToken
            );
            log.warn(
                    "Kite token exchange rejected: category={}, errorType={}, upstreamStatus={}, detail={}",
                    failure.category(),
                    failure.errorType(),
                    failure.upstreamStatus(),
                    failure.diagnosticMessage()
            );
            throw failure;
        } catch (IOException e) {
            log.warn("Kite token exchange failed due to an I/O error: {}", e.getClass().getSimpleName());
            throw KiteTokenExchangeException.apiUnavailable(e);
        } catch (JSONException e) {
            log.warn("Kite token exchange returned an invalid response: {}", e.getClass().getSimpleName());
            throw KiteTokenExchangeException.invalidResponse(e);
        }
    }

    @Override
    public Profile getProfile(String accessToken) {
        try {
            KiteConnect kiteConnect = createClient();
            kiteConnect.setAccessToken(accessToken);
            return kiteConnect.getProfile();
        } catch (KiteException | IOException e) {
            log.error("Failed to fetch user profile for session validation", e);
            throw new AuthException("Kite session validation failed: " + e.getMessage(), e);
        }
    }
}