package com.marketdata.connectivity.provider;

import com.marketdata.auth.service.AngelOneAuthService;
import com.marketdata.auth.service.AngelOneSession;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.AngelOneWebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AngelOneLiveMarketDataProviderTest {

    private final ApplicationProperties properties = AngelOneTestProperties.with(
            AngelOneTestProperties.liveAngelOne(3, 1000, "QUOTE"));
    private final AngelOneAuthService authService = mock(AngelOneAuthService.class);
    private final AngelOneWebSocketConnectionManager connectionManager = mock(AngelOneWebSocketConnectionManager.class);
    private final HeartbeatMonitor heartbeatMonitor = mock(HeartbeatMonitor.class);
    private final WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.of("ANGEL_ONE_WS_CONN_0"));

    private AngelOneLiveMarketDataProvider provider(ApplicationProperties props) {
        return new AngelOneLiveMarketDataProvider(props, authService, connectionManager, heartbeatMonitor);
    }

    @Test
    void providerIdIsStableAngelOneIdentifierMatchingRustBridgeProvider() {
        assertEquals("angel_one", provider(properties).providerId());
        assertTrue(provider(properties).isEnabled());
        assertFalse(provider(HistoricalTestProperties.create()).isEnabled());
    }

    @Test
    void isConnectedDelegatesToPrimaryConnectionState() {
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));
        assertFalse(provider(properties).isConnected());

        connection.setState(ConnectionState.CONNECTED);
        assertTrue(provider(properties).isConnected());

        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.empty());
        assertFalse(provider(properties).isConnected());
    }

    @Test
    void isAuthenticatedRequiresEnabledFeedAndLiveSessionWithoutTriggeringLogin() {
        when(authService.currentSession()).thenReturn(Optional.of(
                new AngelOneSession("j", "r", "f", Instant.EPOCH, Instant.MAX)));
        assertTrue(provider(properties).isAuthenticated());
        assertFalse(provider(HistoricalTestProperties.create()).isAuthenticated());

        when(authService.currentSession()).thenReturn(Optional.empty());
        assertFalse(provider(properties).isAuthenticated());
        verify(authService, never()).getOrCreateSession();
        verify(authService, never()).login();
    }

    @Test
    void millisSinceLastFrameReadsHeartbeatSilence() {
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));
        when(heartbeatMonitor.getLastActivity(connection.getConnectionId())).thenReturn(Instant.now());
        when(heartbeatMonitor.getSilenceDuration(connection.getConnectionId())).thenReturn(Duration.ofMillis(1500));

        assertEquals(1500L, provider(properties).millisSinceLastFrame());

        when(heartbeatMonitor.getLastActivity(connection.getConnectionId())).thenReturn(Instant.EPOCH);
        assertEquals(-1L, provider(properties).millisSinceLastFrame());

        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.empty());
        assertEquals(-1L, provider(properties).millisSinceLastFrame());
    }

    @Test
    void limitsReflectDocumentedConnectionAndTokenQuotas() {
        AngelOneLiveMarketDataProvider provider = provider(properties);

        assertEquals(AngelOneLiveMarketDataProvider.CONSERVATIVE_LIVE_REQUESTS_PER_SECOND, provider.maxRequestsPerSecond());
        assertEquals(1000, provider.maxSubscribedInstrumentsPerConnection());
        assertEquals(3, provider.maxConcurrentConnections());
    }

    @Test
    void capabilitiesHonestlyReportLiveFeedAsNotYetVerified() {
        ProviderCapabilities capabilities = provider(properties).capabilities();

        assertEquals("angel_one", capabilities.providerId());
        assertFalse(capabilities.liveMarketDataSupported());
        assertFalse(capabilities.historicalDataSupported());
        assertTrue(capabilities.instrumentMasterSupported());
        assertEquals(Set.of("NSE", "BSE", "MCX", "NCDEX"), capabilities.supportedExchanges());
        assertEquals(3, capabilities.maxWebsocketConnections());
        assertEquals(1000, capabilities.maxTokensPerConnection());
        assertEquals(5, capabilities.maxDepthLevels());
        assertTrue(capabilities.notes().contains("BLOCKED"));
    }

    @Test
    void registryDiscoversAngelOneAlongsideOtherProviders() {
        LiveProviderRegistry registry = new LiveProviderRegistry(List.of(provider(properties)));

        assertTrue(registry.find("ANGEL_ONE").isPresent());
    }
}
