package com.marketdata.connectivity.connection;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class ConnectionRegistry {

    private final Map<ConnectionIdentifier, WebSocketConnection> connections = new ConcurrentHashMap<>();

    public ConnectionRegistry() {
        this(1);
    }

    @Autowired
    public ConnectionRegistry(ApplicationProperties properties) {
        this(properties.provider().kite().maxWebsocketConnections());
    }

    private ConnectionRegistry(int count) {
        for (int i = 0; i < count; i++) {
            register(new WebSocketConnection(new ConnectionIdentifier("WS_CONN_" + i)));
        }
    }

    public void register(WebSocketConnection connection) {
        connections.put(connection.getConnectionId(), connection);
    }

    public Optional<WebSocketConnection> get(ConnectionIdentifier id) {
        return Optional.ofNullable(connections.get(id));
    }

    public WebSocketConnection getPrimary() {
        return connections.get(ConnectionIdentifier.primary());
    }

    public Collection<WebSocketConnection> getAll() {
        return Collections.unmodifiableCollection(connections.values());
    }
}