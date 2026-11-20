package com.marketdata.connectivity.provider;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionState;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Set;

/**
 * Dhan's implementation of the generic {@link LiveMarketDataProvider} contract, modelled
 * on {@link KiteLiveMarketDataProvider}: a thin facade over
 * {@link DhanWebSocketConnectionManager}, {@link DhanAuthService} and validated
 * {@code ApplicationProperties.Dhan} configuration. Discovered automatically by
 * {@link LiveProviderRegistry}.
 *
 * <p>Live-feed runtime against the real Dhan service is NOT verified (no Dhan credentials
 * were available when this adapter was written); see {@link #capabilities()}.</p>
 */
@Component
public class DhanLiveMarketDataProvider implements LiveMarketDataProvider {

    public static final String PROVIDER_ID = "dhan";

    /**
     * Dhan documents no per-second rate limit for Live Market Feed subscribe messages -
     * the feed is limited by connection count (5) and instruments per connection (5000),
     * with at most 100 instruments per subscribe message. This is a conservative,
     * self-imposed pacing value, NOT a documented Dhan limit.
     */
    static final int CONSERVATIVE_LIVE_REQUESTS_PER_SECOND = 1;

    private final ApplicationProperties properties;
    private final DhanAuthService authService;
    private final DhanWebSocketConnectionManager connectionManager;
    private final HeartbeatMonitor heartbeatMonitor;

    public DhanLiveMarketDataProvider(
            ApplicationProperties properties,
            DhanAuthService authService,
            DhanWebSocketConnectionManager connectionManager,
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
        return properties.provider().dhan().liveFeedEnabled();
    }

    @Override
    public boolean isConnected() {
        return connectionManager.getPrimaryConnection()
                .map(connection -> connection.getState() == ConnectionState.CONNECTED)
                .orElse(false);
    }

    @Override
    public boolean isAuthenticated() {
        // Static token: "authenticated" means configured, well-formed and not rejected by
        // Dhan. Dhan offers no token-introspection endpoint on the feed itself.
        return isEnabled() && authService.hasUsableCredentials();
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
        return properties.provider().dhan().maxTokensPerConnection();
    }

    @Override
    public int maxConcurrentConnections() {
        return properties.provider().dhan().maxWebsocketConnections();
    }

    @Override
    public ProviderCapabilities capabilities() {
        ApplicationProperties.Dhan dhan = properties.provider().dhan();
        return new ProviderCapabilities(
                PROVIDER_ID,
                // Not "working, tested" live: offline unit-tested only, never run against Dhan.
                // F remediation: the previous wording here ("the sidecar does not yet dispatch
                // provider-tagged frames to dhan-decoder") was stale -- RustFrameForwardingBridge
                // already tags every Dhan frame with PROVIDER_ID and rust/sidecar's
                // decode_for_provider() already routes "dhan" to dhan_decoder::decode (see
                // rust/sidecar/src/main.rs, B1/B2 tests). The only real remaining blocker is the
                // lack of live Dhan credentials/fixtures to verify end-to-end.
                false,
                dhan.enabled(),
                true,
                Set.of("NSE", "BSE", "MCX"),
                dhan.maxWebsocketConnections(),
                dhan.maxTokensPerConnection(),
                5,
                "Live feed adapter (JavaNetDhanWebSocketClient + RustFrameForwardingBridge + "
                        + "rust/dhan-decoder) implemented, wired end-to-end (frames are provider-tagged and "
                        + "routed to dhan-decoder by the Rust sidecar) and unit-tested offline only. BLOCKED: "
                        + "no live Dhan credentials or captured real-feed fixtures to verify against the "
                        + "actual broker feed. Limits per https://dhanhq.co/docs/v2/live-market-feed/ (5 "
                        + "connections, 5000 instruments/connection); depth = 5 levels (Full packet)."
        );
    }
}
