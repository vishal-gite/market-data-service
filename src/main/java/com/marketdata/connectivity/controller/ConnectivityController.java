package com.marketdata.connectivity.controller;

import com.marketdata.connectivity.controller.dto.ConnectionStatusResponseDto;
import com.marketdata.connectivity.controller.dto.ForceReconnectResponseDto;
import com.marketdata.connectivity.health.ConnectionHealthMonitor;
import com.marketdata.connectivity.manager.WebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionHealthSnapshot;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1/connectivity")
public class ConnectivityController {

    private final ConnectionHealthMonitor healthMonitor;
    private final WebSocketConnectionManager connectionManager;

    public ConnectivityController(
            ConnectionHealthMonitor healthMonitor,
            WebSocketConnectionManager connectionManager
    ) {
        this.healthMonitor = healthMonitor;
        this.connectionManager = connectionManager;
    }

    @GetMapping("/status")
    public ResponseEntity<List<ConnectionStatusResponseDto>> getAllStatuses() {
        List<ConnectionHealthSnapshot> snapshots = healthMonitor.inspectAll();
        List<ConnectionStatusResponseDto> dtos = snapshots.stream()
                .map(s -> new ConnectionStatusResponseDto(
                        s.connectionId().value(),
                        s.state(),
                        s.totalFramesReceived(),
                        s.totalBytesReceived(),
                        s.totalReconnections(),
                        s.connectedSince(),
                        s.lastHeartbeatAt(),
                        s.silenceDurationMs(),
                        s.isStalled()
                ))
                .toList();
        return ResponseEntity.ok(dtos);
    }

    @GetMapping("/status/{connectionId}")
    public ResponseEntity<ConnectionStatusResponseDto> getStatusById(@PathVariable String connectionId) {
        ConnectionHealthSnapshot s = healthMonitor.inspect(ConnectionIdentifier.of(connectionId));
        return ResponseEntity.ok(new ConnectionStatusResponseDto(
                s.connectionId().value(),
                s.state(),
                s.totalFramesReceived(),
                s.totalBytesReceived(),
                s.totalReconnections(),
                s.connectedSince(),
                s.lastHeartbeatAt(),
                s.silenceDurationMs(),
                s.isStalled()
        ));
    }

    @PostMapping("/reconnect")
    public ResponseEntity<ForceReconnectResponseDto> forceReconnect(
            @RequestParam(defaultValue = "WS_CONN_0") String connectionId
    ) {
        ConnectionIdentifier id = ConnectionIdentifier.of(connectionId);
        connectionManager.forceReconnect(id);

        return ResponseEntity.accepted().body(new ForceReconnectResponseDto(
                id.value(),
                "ACCEPTED",
                "Force reconnect initiated on virtual thread scheduler",
                Instant.now()
        ));
    }
}