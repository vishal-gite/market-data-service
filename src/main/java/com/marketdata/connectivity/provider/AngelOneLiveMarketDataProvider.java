package com.marketdata.connectivity.provider;

import com.marketdata.auth.service.AngelOneAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.AngelOneWebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionState;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Set;

/**
 * Angel One's implementation of the generic {@link LiveMarketDataProvider} contract, modelled on
 * {@link DhanLiveMarketDataProvider}: a thin facade over {@link AngelOneWebSocketConnectionManager},
 * {@link AngelOneAuthService} and validated {@code ApplicationProperties.AngelOne} configuration.
 * Discovered automatically by {@link LiveProviderRegistry}.
 *
 * <p>Live-feed runtime against the real Angel One service is NOT verified (no Angel One
 * credentials were available when this adapter was written); see {@link #capabilities()}.</p>
 */
@Component
public class AngelOneLiveMarketDataProvider implements LiveMarketDataProvider {

    public static final String PROVIDER_ID = "angel_one";

    /**
     * Angel One documents no rate limit for WebSocket subscribe messages (only 3 connections per
     * client code and 1000 token subscriptions per session). Conservative self-imposed pacing,
     * NOT a documented Angel One limit.
     */
    static final int CONSERVATIVE_LIVE_REQUESTS_PER_SECOND = 1;

    private final ApplicationProperties properties;
    private final AngelOneAuthService authService;
    private final AngelOneWebSocketConnectionManager connectionManager;
    private final HeartbeatMonitor heartbeatMonitor;

    public AngelOneLiveMarketDataProvider(
            ApplicationProperties properties,
            AngelOneAuthService authService,
            AngelOneWebSocketConnectionManager connectionManager,
            HeartbeatMonitor heartbeatMonitor
    ) {
        this.properties = properties;
        this.authService = authService;
        this.connectionManager = connectionManager;
        this.heartbeatMonitor = heartbeatMonitor;
    }

    @Override
    public String providerId() {
        return PROVIDER_ID;
    }

    @Override
    public boolean isEnabled() {
        return properties.provider().angelOne().liveFeedEnabled();
    }

    @Override
    public boolean isConnected() {
        return connectionManager.getPrimaryConnection()
                .map(connection -> connection.getState() == ConnectionState.CONNECTED)
                .orElse(false);
    }

    @Override
    public boolean isAuthenticated() {
        // Authenticated = a login-issued session exists in memory and has not passed its
        // midnight-IST expiry. Never triggers a login.
        return isEnabled() && authService.currentSession().isPresent();
    }

    @Override
    public long millisSinceLastFrame() {
        return connectionManager.getPrimaryConnection()
                .map(this::silenceDurationMs)
                .orElse(-1L);
    }

    private long silenceDurationMs(WebSocketConnection connection) {
        Instant last = heartbeatMonitor.getLastActivity(connection.getConnectionId());
        if (last == null || Instant.EPOCH.equals(last)) {
            return -1L;
        }
        return heartbeatMonitor.getSilenceDuration(connection.getConnectionId()).toMillis();
    }

    @Override
    public int maxRequestsPerSecond() {
        return CONSERVATIVE_LIVE_REQUESTS_PER_SECOND;
    }

    @Override
    public int maxSubscribedInstrumentsPerConnection() {
        return properties.provider().angelOne().maxTokensPerConnection();
    }

    @Override
    public int maxConcurrentConnections() {
        return properties.provider().angelOne().maxWebsocketConnections();
    }

    @Override
    public ProviderCapabilities capabilities() {
        ApplicationProperties.AngelOne angelOne = properties.provider().angelOne();
        return new ProviderCapabilities(
                PROVIDER_ID,
                // Not "working, tested" live: offline unit-tested only, never run against Angel One,
                // and sidecar dispatch to angel-decoder is wired separately.
                false,
                false,
                true,
                Set.of("NSE", "BSE", "MCX", "NCDEX"),
                angelOne.maxWebsocketConnections(),
                angelOne.maxTokensPerConnection(),
                5,
                "Live feed adapter (JavaNetAngelOneWebSocketClient + rust/angel-decoder) implemented and "
                        + "unit-tested offline only. BLOCKED: no live Angel One credentials to verify login or "
                        + "the real feed. Limits per https://smartapi.angelbroking.com/docs/WebSocket2 (3 "
                        + "connections per client code, 1000 token subscriptions per session); depth = 5 levels "
                        + "(Snap Quote best-five). 20-level DEPTH mode is not supported."
        );
    }
}
