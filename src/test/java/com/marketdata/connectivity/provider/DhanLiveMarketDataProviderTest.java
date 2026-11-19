package com.marketdata.connectivity.provider;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DhanLiveMarketDataProviderTest {

    private final ApplicationProperties properties = DhanTestProperties.liveEnabled();
    private final DhanAuthService authService = mock(DhanAuthService.class);
    private final DhanWebSocketConnectionManager connectionManager = mock(DhanWebSocketConnectionManager.class);
    private final HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
    private final WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.of("DHAN_WS_CONN_0"));

    private DhanLiveMarketDataProvider provider(ApplicationProperties props) {
        return new DhanLiveMarketDataProvider(props, authService, connectionManager, heartbeatMonitor);
    }

    @Test
    void providerIdIsStableLowercaseDhanIdentifier() {
        assertEquals("dhan", provider(properties).providerId());
        assertTrue(provider(properties).isEnabled());
        assertFalse(provider(HistoricalTestProperties.create()).isEnabled());
    }

    @Test
    void isConnectedDelegatesToPrimaryConnectionState() {
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));
        assertFalse(provider(properties).isConnected());

        connection.setState(ConnectionState.CONNECTED);
        assertTrue(provider(properties).isConnected());
    }

    @Test
    void isConnectedIsFalseWithoutConnections() {
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.empty());
        assertFalse(provider(properties).isConnected());
    }

    @Test
    void isAuthenticatedRequiresEnabledFeedAndUsableStaticCredentials() {
        when(authService.hasUsableCredentials()).thenReturn(true);
        assertTrue(provider(properties).isAuthenticated());
        assertFalse(provider(HistoricalTestProperties.create()).isAuthenticated());

        when(authService.hasUsableCredentials()).thenReturn(false);
        assertFalse(provider(properties).isAuthenticated());
    }

    @Test
    void millisSinceLastFrameReadsHeartbeatSilence() {
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));
        when(heartbeatMonitor.getLastActivity(connection.getConnectionId())).thenReturn(Instant.now());
        when(heartbeatMonitor.getSilenceDuration(connection.getConnectionId())).thenReturn(Duration.ofMillis(4200));

        assertEquals(4200L, provider(properties).millisSinceLastFrame());
    }

    @Test
    void millisSinceLastFrameIsUnknownWithoutAnyFrameOrConnection() {
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));
        when(heartbeatMonitor.getLastActivity(connection.getConnectionId())).thenReturn(Instant.EPOCH);
        assertEquals(-1L, provider(properties).millisSinceLastFrame());

        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.empty());
        assertEquals(-1L, provider(properties).millisSinceLastFrame());
    }

    @Test
    void rateLimitPolicyReflectsDocumentedConnectionLimitsAndConservativePacing() {
        DhanLiveMarketDataProvider provider = provider(properties);

        assertEquals(DhanLiveMarketDataProvider.CONSERVATIVE_LIVE_REQUESTS_PER_SECOND, provider.maxRequestsPerSecond());
        assertEquals(5000, provider.maxSubscribedInstrumentsPerConnection());
        assertEquals(5, provider.maxConcurrentConnections());
    }

    @Test
    void capabilitiesHonestlyReportLiveFeedAsNotYetVerified() {
        ProviderCapabilities capabilities = provider(properties).capabilities();

        assertEquals("dhan", capabilities.providerId());
        assertFalse(capabilities.liveMarketDataSupported());
        assertEquals(properties.provider().dhan().enabled(), capabilities.historicalDataSupported());
        assertEquals(5, capabilities.maxWebsocketConnections());
        assertEquals(5000, capabilities.maxTokensPerConnection());
        assertTrue(capabilities.notes().contains("BLOCKED"));
    }
}
