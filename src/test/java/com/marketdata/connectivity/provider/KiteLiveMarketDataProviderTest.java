package com.marketdata.connectivity.provider;

import com.marketdata.connectivity.session.BrokerSessionClient;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.manager.WebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionHealthSnapshot;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class KiteLiveMarketDataProviderTest {

    private final ApplicationProperties properties = HistoricalTestProperties.create();

    @Test
    void providerIdIsStableKiteIdentifier() {
        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), mock(WebSocketConnectionManager.class),
                mock(ConnectionHealthMonitor.class));

        assertEquals("kite", provider.providerId());
        assertTrue(provider.isEnabled());
    }

    @Test
    void isConnectedDelegatesToRealPrimaryConnectionState() {
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setState(ConnectionState.CONNECTED);
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));

        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), connectionManager, mock(ConnectionHealthMonitor.class));

        assertTrue(provider.isConnected());
    }

    @Test
    void isConnectedIsFalseWhenNoPrimaryConnectionExists() {
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.empty());

        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), connectionManager, mock(ConnectionHealthMonitor.class));

        assertFalse(provider.isConnected());
    }

    @Test
    void isAuthenticatedDelegatesToRealBrokerSessionClient() {
        BrokerSessionClient authService = mock(BrokerSessionClient.class);
        when(authService.current()).thenReturn(Optional.of(new BrokerSessionClient.Credentials("key", "token", 1, java.util.UUID.randomUUID())));

        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, authService, mock(WebSocketConnectionManager.class), mock(ConnectionHealthMonitor.class));

        assertTrue(provider.isAuthenticated());
    }

    @Test
    void millisSinceLastFrameReadsRealHealthSnapshotSilence() {
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        ConnectionHealthMonitor healthMonitor = mock(ConnectionHealthMonitor.class);
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.of(connection));
        when(healthMonitor.inspect(connection.getConnectionId())).thenReturn(new ConnectionHealthSnapshot(
                connection.getConnectionId(), ConnectionState.CONNECTED, 10, 1000, 0,
                Instant.now(), Instant.now(), 4200L, false));

        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), connectionManager, healthMonitor);

        assertEquals(4200L, provider.millisSinceLastFrame());
    }

    @Test
    void millisSinceLastFrameIsUnknownWithoutPrimaryConnection() {
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getPrimaryConnection()).thenReturn(Optional.empty());

        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), connectionManager, mock(ConnectionHealthMonitor.class));

        assertEquals(-1L, provider.millisSinceLastFrame());
    }

    @Test
    void rateLimitPolicyReflectsRealConfiguredKiteLimits() {
        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), mock(WebSocketConnectionManager.class),
                mock(ConnectionHealthMonitor.class));

        assertEquals(properties.provider().kite().historicalMaxRequestsPerSecond(), provider.maxRequestsPerSecond());
        assertEquals(properties.provider().kite().maxTokensPerConnection(), provider.maxSubscribedInstrumentsPerConnection());
        assertEquals(properties.provider().kite().maxWebsocketConnections(), provider.maxConcurrentConnections());
    }

    @Test
    void capabilitiesAreSelfReportedFromRealConfiguration() {
        KiteLiveMarketDataProvider provider = new KiteLiveMarketDataProvider(
                properties, mock(BrokerSessionClient.class), mock(WebSocketConnectionManager.class),
                mock(ConnectionHealthMonitor.class));

        ProviderCapabilities capabilities = provider.capabilities();

        assertEquals("kite", capabilities.providerId());
        assertTrue(capabilities.liveMarketDataSupported());
        assertEquals(properties.provider().kite().historicalApiEnabled(), capabilities.historicalDataSupported());
        assertEquals(properties.provider().kite().maxWebsocketConnections(), capabilities.maxWebsocketConnections());
        assertEquals(properties.provider().kite().maxTokensPerConnection(), capabilities.maxTokensPerConnection());
    }
}
