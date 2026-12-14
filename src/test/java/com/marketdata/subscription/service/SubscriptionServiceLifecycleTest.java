package com.marketdata.subscription.service;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.manager.WebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.model.NormalizationContext;
import com.marketdata.normalization.model.PriceScaleSpec;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.subscription.manager.SubscriptionCapacityManager;
import com.marketdata.subscription.manager.SubscriptionModeResolver;
import com.marketdata.subscription.manager.SubscriptionReconciler;
import com.marketdata.subscription.model.SubscriptionMode;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.marketdata.subscription.selection.AdaptiveSubscriptionSelectionEngine;
import com.marketdata.subscription.selection.AntiChurnResult;
import com.marketdata.subscription.selection.AntiChurnSelectionManager;
import com.marketdata.subscription.selection.SelectionMode;
import com.marketdata.subscription.selection.MarketContext;
import com.marketdata.subscription.selection.MarketRegime;
import com.marketdata.subscription.selection.SelectionProperties;
import com.marketdata.subscription.selection.SelectionRunResult;
import org.springframework.web.server.ResponseStatusException;
import com.marketdata.subscription.strategy.SubscriptionStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.net.http.WebSocket;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doThrow;

class SubscriptionServiceLifecycleTest {

    @Test
    void restrictedManualChecksSelectionAndAntiChurnCannotRetainUnselectedRows() {
        var selected = target(101L, SubscriptionMode.QUOTE);
        var older = SubscriptionRecord.createInitial(target(202L, SubscriptionMode.FULL), "primary")
                .withStatus(SubscriptionStatus.ACTIVE, null);
        var repository = mock(SubscriptionRepository.class);
        when(repository.findAllForReconciliation()).thenReturn(List.of(older));
        var client = mock(KiteWebSocketClient.class);
        var connection = connectedPrimary();
        var manager = mock(WebSocketConnectionManager.class);
        when(manager.getConnection(any())).thenReturn(Optional.of(connection));
        var capacity = mock(SubscriptionCapacityManager.class);
        when(capacity.allocateConnectionId(any())).thenReturn("primary");
        var properties = new SelectionProperties();
        properties.setMode(SelectionMode.ADAPTIVE);
        properties.getUniverse().setRestrictLive(true);
        var engine = mock(AdaptiveSubscriptionSelectionEngine.class);
        var evaluated = new SelectionRunResult(java.util.UUID.randomUUID(), Instant.EPOCH, "ADAPTIVE",
                new MarketContext(MarketRegime.NORMAL_VOLATILITY, BigDecimal.ONE, null, null, null, null,
                        Instant.EPOCH, "fixture"), Set.of(selected), List.of(), 1, 1, 0);
        when(engine.evaluate()).thenReturn(evaluated);
        var churn = mock(AntiChurnSelectionManager.class);
        when(churn.apply(eq(Set.of(selected)), eq(List.of()), any(), any(), eq(java.util.Map.of())))
                .thenReturn(new AntiChurnResult(Set.of(selected), java.util.Map.of()));
        var service = new SubscriptionServiceImpl(repository, List.of(), new SubscriptionReconciler(new SubscriptionModeResolver()),
                capacity, manager, client, properties, engine, null, churn, owner());

        var forged = new SubscriptionTarget(202L, selected.tradingSymbol(), selected.exchange(), SubscriptionMode.QUOTE,
                SubscriptionPriority.CRITICAL_SPOT, "manual");
        org.junit.jupiter.api.Assertions.assertThrows(ResponseStatusException.class,
                () -> service.subscribeManual(Set.of(forged)));
        org.mockito.Mockito.verifyNoInteractions(client);

        service.subscribeManual(Set.of(selected));
        verify(client).sendUnsubscribe(connection, List.of(202L));
        verify(client).sendSubscribe(connection, List.of(101L));
        verify(churn).apply(eq(Set.of(selected)), eq(List.of()), any(), any(), eq(java.util.Map.of()));
    }

    @Test
    void dispatchesSubscribeAndRecordsObservationWithoutChangingCommandState() {
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        WebSocketConnection connection = connectedPrimary();
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getConnection(any())).thenReturn(Optional.of(connection));
        SubscriptionCapacityManager capacityManager = mock(SubscriptionCapacityManager.class);
        when(capacityManager.allocateConnectionId(any())).thenReturn("primary");

        SubscriptionServiceImpl service = new SubscriptionServiceImpl(
                repository, List.of(), new SubscriptionReconciler(new SubscriptionModeResolver()),
                capacityManager, connectionManager, client, owner()
        );
        SubscriptionTarget target = target(101L, SubscriptionMode.QUOTE);

        service.subscribeManual(Set.of(target));

        verify(repository).upsertBatch(argThat(records ->
                records.size() == 1 && records.iterator().next().status() == SubscriptionStatus.PENDING_ADD
        ));
        verify(client).sendSubscribe(connection, List.of(101L));
        verify(client).sendSetMode(connection, "QUOTE", List.of(101L));
        verify(repository).updateStatusBatch(
                Set.of(101L), SubscriptionStatus.DISPATCHED, "Manually dispatched to socket primary"
        );
        verify(repository, never()).updateStatusBatch(
                eq(Set.of(101L)), eq(SubscriptionStatus.ACTIVE), anyString()
        );

        service.onNormalizedMarketEvent(new EnrichedNormalizedEvent(
                new NormalizedTick(
                        101L, Instant.parse("2026-11-08T10:00:00Z"), new BigDecimal("12.34"),
                        1, 10L, new BigDecimal("12.34"), null, null, null, null,
                        TimestampSource.MISSING, null
                ),
                RawTickType.LTP, null, null, null, null, null, null, null,
                new NormalizationContext(
                        101L, null, PriceScaleSpec.STANDARD_PAISE, Instant.parse("2026-11-08T10:00:00Z"),
                        null, TimestampSource.MISSING, 0
                )
        ));
        verify(repository).recordObservation(
                101L, Instant.parse("2026-11-08T10:00:00Z"), null
        );
        verify(repository, never()).updateStatusBatch(
                eq(Set.of(101L)), eq(SubscriptionStatus.ACTIVE), anyString()
        );

        when(repository.findByToken(101L)).thenReturn(Optional.of(
                SubscriptionRecord.createInitial(target, "primary")
                        .withStatus(SubscriptionStatus.DISPATCHED, null)
        ));
        service.unsubscribeManual(Set.of(101L));
        verify(client).sendUnsubscribe(connection, List.of(101L));
        verify(repository).updateStatusBatch(
                Set.of(101L), SubscriptionStatus.REMOVED, "Manually unsubscribed from socket"
        );
    }

    @Test
    void dispatchesModeChangeForExistingDesiredSubscription() {
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        WebSocketConnection connection = connectedPrimary();
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getConnection(any())).thenReturn(Optional.of(connection));
        SubscriptionCapacityManager capacityManager = mock(SubscriptionCapacityManager.class);
        when(capacityManager.allocateConnectionId(any())).thenReturn("primary");
        SubscriptionTarget desired = target(202L, SubscriptionMode.FULL);
        SubscriptionStrategy strategy = mock(SubscriptionStrategy.class);
        when(strategy.isEnabled()).thenReturn(true);
        when(strategy.resolveTargets()).thenReturn(Set.of(desired));
        when(repository.findAllForReconciliation()).thenReturn(List.of(
                SubscriptionRecord.createInitial(target(202L, SubscriptionMode.LTP), "primary")
                        .withMode(SubscriptionMode.LTP)
                        .withStatus(SubscriptionStatus.ACTIVE, null)
        ));

        SubscriptionServiceImpl service = new SubscriptionServiceImpl(
                repository, List.of(strategy), new SubscriptionReconciler(new SubscriptionModeResolver()),
                capacityManager, connectionManager, client, owner()
        );

        service.executeReconciliation();

        verify(repository).updateModeBatch(Set.of(202L), SubscriptionMode.FULL);
        verify(client).sendSetMode(connection, "FULL", List.of(202L));
    }

    @Test
    void retriesFailedSubscriptionDispatchOnNextReconciliationCycle() {
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        WebSocketConnection connection = connectedPrimary();
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getConnection(any())).thenReturn(Optional.of(connection));
        SubscriptionCapacityManager capacityManager = mock(SubscriptionCapacityManager.class);
        when(capacityManager.allocateConnectionId(any())).thenReturn("primary");
        SubscriptionTarget target = target(303L, SubscriptionMode.QUOTE);
        SubscriptionStrategy strategy = mock(SubscriptionStrategy.class);
        when(strategy.isEnabled()).thenReturn(true);
        when(strategy.resolveTargets()).thenReturn(Set.of(target));
        SubscriptionRecord failedRecord = SubscriptionRecord.createInitial(target, "primary")
                .withStatus(SubscriptionStatus.FAILED, "temporary dispatch failure");
        when(repository.findAllForReconciliation()).thenReturn(List.of(), List.of(failedRecord));
        doThrow(new IllegalStateException("temporary dispatch failure"))
                .doNothing()
                .when(client).sendSubscribe(connection, List.of(303L));

        SubscriptionServiceImpl service = new SubscriptionServiceImpl(
                repository, List.of(strategy), new SubscriptionReconciler(new SubscriptionModeResolver()),
                capacityManager, connectionManager, client, owner()
        );

        service.executeReconciliation();
        service.executeReconciliation();

        verify(client, org.mockito.Mockito.times(2)).sendSubscribe(connection, List.of(303L));
        verify(repository).updateStatusBatch(
                Set.of(303L), SubscriptionStatus.FAILED, "Socket dispatch failed: temporary dispatch failure"
        );
        verify(repository).updateStatusBatch(
                Set.of(303L), SubscriptionStatus.DISPATCHED, "Subscribe command dispatched to socket primary"
        );
        verify(repository, org.mockito.Mockito.times(2)).upsertBatch(any());
        verify(client).sendSetMode(connection, "QUOTE", List.of(303L));
    }

    @Test
    void preservesPendingAddWhenWebSocketIsDisconnected() {
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getConnection(any())).thenReturn(Optional.empty());
        SubscriptionCapacityManager capacityManager = mock(SubscriptionCapacityManager.class);
        when(capacityManager.allocateConnectionId(any())).thenReturn("primary");
        SubscriptionTarget target = target(404L, SubscriptionMode.LTP);

        SubscriptionServiceImpl service = new SubscriptionServiceImpl(
                repository, List.of(), new SubscriptionReconciler(new SubscriptionModeResolver()),
                capacityManager, connectionManager, client, owner()
        );
        service.subscribeManual(Set.of(target));

        verify(repository).upsertBatch(argThat(records -> {
            SubscriptionRecord pending = records.iterator().next();
            return pending.currentMode() == null
                    && pending.desiredMode() == SubscriptionMode.LTP
                    && pending.status() == SubscriptionStatus.PENDING_ADD;
        }));
        verify(client, never()).sendSubscribe(any(), any());
    }

    @Test
    void removesStaleSubscriptionWhenOwningSocketIsDisconnectedAndDoesNotRepeatRemoval() {
        SubscriptionRepository repository = mock(SubscriptionRepository.class);
        KiteWebSocketClient client = mock(KiteWebSocketClient.class);
        WebSocketConnectionManager connectionManager = mock(WebSocketConnectionManager.class);
        when(connectionManager.getConnection(any())).thenReturn(Optional.empty());
        SubscriptionCapacityManager capacityManager = mock(SubscriptionCapacityManager.class);
        SubscriptionRecord staleRecord = SubscriptionRecord.createInitial(
                target(505L, SubscriptionMode.QUOTE), "primary"
        ).withMode(SubscriptionMode.QUOTE).withStatus(SubscriptionStatus.ACTIVE, null);
        when(repository.findAllForReconciliation()).thenReturn(List.of(staleRecord), List.of());
        SubscriptionStrategy emptyStrategy = mock(SubscriptionStrategy.class);
        when(emptyStrategy.isEnabled()).thenReturn(true);
        when(emptyStrategy.resolveTargets()).thenReturn(Set.of());

        SubscriptionServiceImpl service = new SubscriptionServiceImpl(
                repository, List.of(emptyStrategy), new SubscriptionReconciler(new SubscriptionModeResolver()),
                capacityManager, connectionManager, client, owner()
        );

        service.executeReconciliation();
        service.executeReconciliation();

        verify(repository).updateStatusBatch(
                Set.of(505L), SubscriptionStatus.PENDING_REMOVE, "Queued for dynamic eviction"
        );
        verify(repository).updateStatusBatch(
                Set.of(505L), SubscriptionStatus.REMOVED, "Evicted while owning socket offline"
        );
        verify(client, never()).sendUnsubscribe(any(), any());
    }

    private static WebSocketConnection connectedPrimary() {
        WebSocketConnection connection = new WebSocketConnection(ConnectionIdentifier.primary());
        connection.setSocket(mock(WebSocket.class));
        connection.setState(ConnectionState.CONNECTED);
        return connection;
    }

    private static SubscriptionTarget target(long token, SubscriptionMode mode) {
        return new SubscriptionTarget(
                token, "TEST" + token, "NSE", mode, SubscriptionPriority.CRITICAL_SPOT, "test"
        );
    }
    private LiveGatewayOwnership owner() {
        LiveGatewayOwnership ownership = mock(LiveGatewayOwnership.class);
        when(ownership.acceptsLiveWork()).thenReturn(true);
        return ownership;
    }
}
