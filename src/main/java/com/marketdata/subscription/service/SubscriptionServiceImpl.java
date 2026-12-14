package com.marketdata.subscription.service;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.manager.WebSocketConnectionManager;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.model.ConnectionState;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.websocket.KiteWebSocketClient;
import com.marketdata.subscription.controller.exception.SubscriptionNotFoundException;
import com.marketdata.subscription.manager.SubscriptionCapacityManager;
import com.marketdata.subscription.manager.SubscriptionReconciler;
import com.marketdata.subscription.model.*;
import com.marketdata.subscription.repository.SubscriptionRepository;
import com.marketdata.subscription.strategy.SubscriptionStrategy;
import com.marketdata.subscription.selection.AdaptiveSubscriptionSelectionEngine;
import com.marketdata.subscription.selection.SelectionDecisionAuditService;
import com.marketdata.subscription.selection.SelectionMode;
import com.marketdata.subscription.selection.SelectionProperties;
import com.marketdata.subscription.selection.SelectionRunResult;
import com.marketdata.subscription.selection.AntiChurnResult;
import com.marketdata.subscription.selection.AntiChurnSelectionManager;
import com.marketdata.subscription.selection.SelectionDecision;
import com.marketdata.config.application.ApplicationProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.time.Duration;
import java.time.Instant;

@Service
public class SubscriptionServiceImpl implements SubscriptionService {

    private static final Logger log = LoggerFactory.getLogger(SubscriptionServiceImpl.class);
    private static final Duration OBSERVATION_PERSIST_INTERVAL = Duration.ofSeconds(30);
    private static final String DEFAULT_CONNECTION_ID = "WS_CONN_0";

    private final SubscriptionRepository repository;
    private final List<SubscriptionStrategy> strategies;
    private final SubscriptionReconciler reconciler;
    private final SubscriptionCapacityManager capacityManager;
    private final WebSocketConnectionManager connectionManager;
    private final KiteWebSocketClient webSocketClient;
    private final LiveGatewayOwnership ownership;
    private final SelectionProperties selectionProperties;
    private final AdaptiveSubscriptionSelectionEngine adaptiveSelectionEngine;
    private final SelectionDecisionAuditService selectionAuditService;
    private final AntiChurnSelectionManager antiChurnSelectionManager;

    private final Map<Long, Instant> lastObservationPersisted = new ConcurrentHashMap<>();

    public SubscriptionServiceImpl(
            SubscriptionRepository repository,
            List<SubscriptionStrategy> strategies,
            SubscriptionReconciler reconciler,
            SubscriptionCapacityManager capacityManager,
            WebSocketConnectionManager connectionManager,
            KiteWebSocketClient webSocketClient,
            LiveGatewayOwnership ownership
    ) {
        this(repository, strategies, reconciler, capacityManager, connectionManager, webSocketClient,
                null, null, null, null, ownership);
    }

    @Autowired
    public SubscriptionServiceImpl(
            SubscriptionRepository repository,
            List<SubscriptionStrategy> strategies,
            SubscriptionReconciler reconciler,
            SubscriptionCapacityManager capacityManager,
            WebSocketConnectionManager connectionManager,
            KiteWebSocketClient webSocketClient,
            SelectionProperties selectionProperties,
            AdaptiveSubscriptionSelectionEngine adaptiveSelectionEngine,
            SelectionDecisionAuditService selectionAuditService,
            AntiChurnSelectionManager antiChurnSelectionManager,
            LiveGatewayOwnership ownership
    ) {
        this.repository = repository;
        this.ownership = ownership;
        this.strategies = strategies;
        this.reconciler = reconciler;
        this.capacityManager = capacityManager;
        this.connectionManager = connectionManager;
        this.webSocketClient = webSocketClient;
        this.selectionProperties = selectionProperties;
        this.adaptiveSelectionEngine = adaptiveSelectionEngine;
        this.selectionAuditService = selectionAuditService;
        this.antiChurnSelectionManager = antiChurnSelectionManager;
    }

    @Override
    @Transactional
    public synchronized void executeReconciliation() {
        if (!ownership.acceptsLiveWork()) return;
        reconcile(null);
    }

    private void reconcile(SelectionRunResult preselected) {
        // Restricted socket replay uses the same monitor while resetting rows and dispatching saved targets.
        synchronized (connectionManager) {
            if (ownership.acceptsLiveWork()) reconcileSubscriptions(preselected);
        }
    }

    private void reconcileSubscriptions(SelectionRunResult preselected) {
        log.info("Starting scheduled subscription reconciliation cycle...");
        List<SubscriptionRecord> activeRecords = repository.findAllForReconciliation();
        capacityManager.rebuildAllocationCounts(activeRecords);

        SelectionMode selectionMode = selectionProperties == null
                ? SelectionMode.LEGACY
                : selectionProperties.getMode();
        Set<SubscriptionTarget> legacyTargets = selectionMode == SelectionMode.ADAPTIVE
                ? Set.of()
                : resolveStrategyTargets();
        Set<SubscriptionTarget> desiredTargets = legacyTargets;
        if (selectionMode != SelectionMode.LEGACY) {
            SelectionRunResult adaptive = preselected == null ? adaptiveSelectionEngine.evaluate() : preselected;
            if (selectionProperties.getUniverse().getDeploymentPolicy()
                    != SelectionProperties.DeploymentPolicy.SINGLE_UNDERLYING) {
                Map<String, Double> rankingScores = adaptive.decisions().stream()
                        .filter(decision -> decision.rankingScore() != null)
                        .collect(java.util.stream.Collectors.toMap(
                                SelectionDecision::contractIdentity,
                                SelectionDecision::rankingScore,
                                Math::max
                        ));
                var retentionCandidates = selectionProperties.getUniverse().isRestrictLive()
                        ? retainedWithinSelection(activeRecords, adaptive.targets()) : activeRecords;
                AntiChurnResult antiChurn = antiChurnSelectionManager.apply(adaptive.targets(), retentionCandidates,
                        Instant.now(), java.time.LocalDate.now(MarketTimeConstants.IST_ZONE_ID), rankingScores);
                adaptive = applyAntiChurn(adaptive, antiChurn);
            }
            if (selectionAuditService != null) {
                selectionAuditService.persist(adaptive, selectionMode == SelectionMode.SHADOW
                        ? legacyTargets : Set.of());
            }
            if (selectionMode == SelectionMode.ADAPTIVE) {
                desiredTargets = adaptive.targets();
            } else {
                log.info("Shadow selection run {}: legacy={}, adaptive={}, added={}, removed={}",
                        adaptive.runId(), legacyTargets.size(), adaptive.targets().size(),
                        differenceCount(adaptive.targets(), legacyTargets),
                        differenceCount(legacyTargets, adaptive.targets()));
            }
        }
        SubscriptionPlan plan = reconciler.computeReconciliationPlan(desiredTargets, activeRecords);
        if (plan.isEmpty()) {
            log.info("Subscription state is perfectly aligned. No action needed.");
            return;
        }

        capacityManager.validateCapacity(
                plan.tokensToSubscribe().size(),
                activeRecords.size() - plan.tokensToUnsubscribe().size()
        );

        applySubscriptionPlan(plan, activeRecords);
    }

    private List<SubscriptionRecord> retainedWithinSelection(List<SubscriptionRecord> records,
                                                              Set<SubscriptionTarget> selected) {
        var identities = selected.stream().collect(java.util.stream.Collectors.toMap(
                SubscriptionTarget::instrumentToken, SubscriptionTarget::contractIdentity));
        return records.stream().filter(record -> identities.containsKey(record.instrumentToken())
                && identities.get(record.instrumentToken()).equals(record.contractIdentity())).toList();
    }

    private SelectionRunResult applyAntiChurn(SelectionRunResult run, AntiChurnResult antiChurn) {
        Set<String> selectedIdentities = antiChurn.targets().stream()
                .map(SubscriptionTarget::contractIdentity)
                .collect(java.util.stream.Collectors.toSet());
        Map<String, String> adjustmentReasons = antiChurn.adjustedReasons();
        Map<String, SubscriptionTarget> selectedTargets = antiChurn.targets().stream().collect(
                java.util.stream.Collectors.toMap(SubscriptionTarget::contractIdentity, target -> target));
        List<SelectionDecision> decisions = new ArrayList<>();
        Set<String> existing = new HashSet<>();
        for (SelectionDecision decision : run.decisions()) {
            existing.add(decision.contractIdentity());
            boolean selected = selectedIdentities.contains(decision.contractIdentity());
            String reason = adjustmentReasons.get(decision.contractIdentity());
            if (selected) {
                decisions.add(decision.withTarget(true,
                        reason == null && !decision.selected() ? "RETAINED_BY_ANTI_CHURN" : reason,
                        null, selectedTargets.get(decision.contractIdentity())));
            } else if (!selected && decision.selected()) {
                String rejection = reason == null ? "DEFERRED_BY_ANTI_CHURN" : reason;
                decisions.add(decision.withTarget(false, "REJECTED", rejection, null));
            } else {
                decisions.add(decision);
            }
        }
        for (SubscriptionTarget target : antiChurn.targets()) {
            if (existing.contains(target.contractIdentity())) continue;
            decisions.add(new SelectionDecision(
                    run.runId(), run.selectedAt(), run.selectionMode(), target.contractIdentity(),
                    target.instrumentToken(), target.tradingSymbol(), target.exchange(),
                    target.instrumentMasterVersion(), target.underlying(), target.expiry(), target.strike(),
                    target.instrumentType(), target.instrumentType(), target.segment(), true, true,
                    adjustmentReasons.getOrDefault(target.contractIdentity(), "RETAINED_BY_ANTI_CHURN"),
                    null, run.context().regime(), null, null, target.tier(), target.requestedMode(),
                    target.priority(), null, Map.of()
            ));
        }
        int selectedCount = selectedIdentities.size();
        return new SelectionRunResult(run.runId(), run.selectedAt(), run.selectionMode(), run.context(),
                antiChurn.targets(), List.copyOf(decisions), decisions.size(), selectedCount,
                Math.max(0, decisions.size() - selectedCount));
    }

    private Set<SubscriptionTarget> resolveStrategyTargets() {
        Set<SubscriptionTarget> targets = new HashSet<>();
        for (SubscriptionStrategy strategy : strategies) {
            if (!strategy.isEnabled()) continue;
            try {
                targets.addAll(strategy.resolveTargets());
            } catch (Exception e) {
                log.error("Strategy {} failed to resolve targets", strategy.getStrategyName(), e);
            }
        }
        return targets;
    }

    private int differenceCount(Set<SubscriptionTarget> left, Set<SubscriptionTarget> right) {
        Set<String> rightIdentities = right.stream().map(SubscriptionTarget::contractIdentity)
                .collect(java.util.stream.Collectors.toSet());
        return (int) left.stream().map(SubscriptionTarget::contractIdentity)
                .filter(identity -> !rightIdentities.contains(identity)).count();
    }

    private void applySubscriptionPlan(SubscriptionPlan plan, List<SubscriptionRecord> activeRecords) {
        // 1. Unsubscriptions: PENDING_REMOVE -> dispatch unsubscribe -> REMOVED
        if (!plan.tokensToUnsubscribe().isEmpty()) {
            Set<Long> tokensToEvict = plan.tokensToUnsubscribe();
            log.info("Unsubscribing {} tokens from WebSocket feed", tokensToEvict.size());
            repository.updateStatusBatch(tokensToEvict, SubscriptionStatus.PENDING_REMOVE, "Queued for dynamic eviction");
            Map<Long, SubscriptionRecord> recordsByToken = activeRecords.stream()
                    .collect(java.util.stream.Collectors.toMap(
                            SubscriptionRecord::instrumentToken, record -> record, (first, ignored) -> first));
            Map<String, List<Long>> tokensByConnection = new TreeMap<>();
            for (Long token : tokensToEvict) {
                SubscriptionRecord record = recordsByToken.get(token);
                if (record == null || record.allocatedConnectionId() == null) {
                    throw new IllegalStateException("Cannot unsubscribe token without a recorded connection owner: " + token);
                }
                tokensByConnection.computeIfAbsent(record.allocatedConnectionId(), ignored -> new ArrayList<>()).add(token);
            }
            for (Map.Entry<String, List<Long>> entry : tokensByConnection.entrySet()) {
                ConnectionIdentifier connectionId = new ConnectionIdentifier(entry.getKey());
                Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connectionId);
                if (activeConnOpt.isPresent()) {
                    WebSocketConnection conn = activeConnOpt.get();
                    for (List<Long> batch : chunkList(entry.getValue(), 100)) {
                        Set<Long> batchSet = new HashSet<>(batch);
                        try {
                            webSocketClient.sendUnsubscribe(conn, batch);
                            repository.updateStatusBatch(batchSet, SubscriptionStatus.REMOVED,
                                    "Unsubscribed from socket " + connectionId.value());
                            batchSet.forEach(lastObservationPersisted::remove);
                            batchSet.forEach(ignored -> capacityManager.releaseConnectionSlot(connectionId.value()));
                        } catch (Exception e) {
                            log.error("Failed to dispatch unsubscription batch on connection [{}]", connectionId.value(), e);
                            repository.updateStatusBatch(batchSet, SubscriptionStatus.FAILED,
                                    "Unsubscribe dispatch failed: " + e.getMessage());
                        }
                    }
                } else {
                    log.warn("Socket [{}] offline during unsubscribe; clearing {} local subscriptions.",
                            connectionId.value(), entry.getValue().size());
                    repository.updateStatusBatch(new HashSet<>(entry.getValue()), SubscriptionStatus.REMOVED,
                            "Evicted while owning socket offline");
                    entry.getValue().forEach(lastObservationPersisted::remove);
                    entry.getValue().forEach(ignored -> capacityManager.releaseConnectionSlot(connectionId.value()));
                }
            }
        }

        // 2. New subscriptions: persist command state only after the socket dispatch succeeds.
        if (!plan.tokensToSubscribe().isEmpty()) {
            List<SubscriptionRecord> newRecords = new ArrayList<>();
            Map<String, List<Long>> connectionToTokens = new HashMap<>();
            Map<SubscriptionMode, Map<String, List<Long>>> modeAndConnToTokens = new EnumMap<>(SubscriptionMode.class);
            Set<Long> dispatchedTokens = new HashSet<>();

            for (SubscriptionTarget target : plan.tokensToSubscribe()) {
                String assignedConn = resolveSafeConnectionId(capacityManager.allocateConnectionId(target));
                newRecords.add(SubscriptionRecord.createInitial(target, assignedConn));

                connectionToTokens.computeIfAbsent(assignedConn, k -> new ArrayList<>()).add(target.instrumentToken());
                modeAndConnToTokens
                        .computeIfAbsent(target.requestedMode(), k -> new HashMap<>())
                        .computeIfAbsent(assignedConn, k -> new ArrayList<>())
                        .add(target.instrumentToken());
            }

            repository.upsertBatch(newRecords);
            log.info("Created {} PENDING_ADD subscription records in database", newRecords.size());

            for (Map.Entry<String, List<Long>> entry : connectionToTokens.entrySet()) {
                ConnectionIdentifier connId = new ConnectionIdentifier(entry.getKey());
                List<Long> tokens = entry.getValue();
                Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connId);

                if (activeConnOpt.isEmpty()) {
                    log.warn("WebSocketConnection [{}] is not CONNECTED. Keeping {} subscriptions in PENDING_ADD state.",
                            connId.value(), tokens.size());
                    continue;
                }

                WebSocketConnection conn = activeConnOpt.get();
                for (List<Long> batch : chunkList(tokens, 100)) {
                    Set<Long> batchSet = new HashSet<>(batch);
                    try {
                        webSocketClient.sendSubscribe(conn, batch);
                        repository.updateStatusBatch(
                                batchSet,
                                SubscriptionStatus.DISPATCHED,
                                "Subscribe command dispatched to socket " + connId.value()
                        );
                        dispatchedTokens.addAll(batchSet);
                    } catch (Exception e) {
                        log.error("Failed to dispatch new subscription batch to websocket connection [{}]", connId.value(), e);
                        repository.updateStatusBatch(
                                batchSet,
                                SubscriptionStatus.FAILED,
                                "Socket dispatch failed: " + e.getMessage()
                        );
                    }
                }
            }

            // Reflect the wire mode only after the mode command is locally dispatched.
            for (Map.Entry<SubscriptionMode, Map<String, List<Long>>> modeEntry : modeAndConnToTokens.entrySet()) {
                SubscriptionMode mode = modeEntry.getKey();
                for (Map.Entry<String, List<Long>> connEntry : modeEntry.getValue().entrySet()) {
                    ConnectionIdentifier connId = new ConnectionIdentifier(connEntry.getKey());
                    Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connId);
                    if (activeConnOpt.isEmpty()) {
                        continue;
                    }

                    WebSocketConnection conn = activeConnOpt.get();
                    List<Long> ready = connEntry.getValue().stream().filter(dispatchedTokens::contains).toList();
                    for (List<Long> batch : chunkList(ready, 100)) {
                        try {
                            webSocketClient.sendSetMode(conn, mode.name(), batch);
                            repository.updateModeBatch(new HashSet<>(batch), mode);
                        } catch (Exception e) {
                            log.error("Failed to set initial mode {} on connection [{}]", mode.name(), connId.value(), e);
                        }
                    }
                }
            }
        }

        // 3. Mode Modifications
        for (Map.Entry<SubscriptionMode, Set<Long>> entry : plan.tokensToChangeMode().entrySet()) {
            SubscriptionMode newMode = entry.getKey();
            Set<Long> tokensToChange = entry.getValue();
            Map<Long, SubscriptionRecord> recordsByToken = activeRecords.stream()
                    .collect(java.util.stream.Collectors.toMap(
                            SubscriptionRecord::instrumentToken, record -> record, (first, ignored) -> first));
            Map<String, List<Long>> tokensByConnection = new TreeMap<>();
            for (Long token : tokensToChange) {
                SubscriptionRecord record = recordsByToken.get(token);
                if (record == null || record.allocatedConnectionId() == null) {
                    throw new IllegalStateException("Cannot change mode without a recorded connection owner: " + token);
                }
                tokensByConnection.computeIfAbsent(record.allocatedConnectionId(), ignored -> new ArrayList<>()).add(token);
            }
            for (Map.Entry<String, List<Long>> ownerEntry : tokensByConnection.entrySet()) {
                ConnectionIdentifier connectionId = new ConnectionIdentifier(ownerEntry.getKey());
                Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connectionId);
                if (activeConnOpt.isEmpty()) {
                    log.warn("Socket [{}] unavailable; leaving persisted mode unchanged for {} tokens.",
                            connectionId.value(), ownerEntry.getValue().size());
                    continue;
                }
                WebSocketConnection conn = activeConnOpt.get();
                for (List<Long> batch : chunkList(ownerEntry.getValue(), 100)) {
                    try {
                        webSocketClient.sendSetMode(conn, newMode.name(), batch);
                        repository.updateModeBatch(new HashSet<>(batch), newMode);
                    } catch (Exception e) {
                        log.error("Failed to dispatch mode change batch ({}) to websocket connection [{}]",
                                newMode.name(), connectionId.value(), e);
                    }
                }
            }
        }
    }

    @Override
    @Transactional
    public synchronized void subscribeManual(Set<SubscriptionTarget> targets) {
        ownership.requireLiveWork();
        if (selectionProperties != null && selectionProperties.getUniverse().isRestrictLive()) {
            var current = adaptiveSelectionEngine.evaluate();
            var selected = current.targets().stream()
                    .collect(java.util.stream.Collectors.toMap(SubscriptionTarget::instrumentToken, target -> target));
            for (var requested : targets) {
                var authoritative = selected.get(requested.instrumentToken());
                if (authoritative == null || !authoritative.tradingSymbol().equalsIgnoreCase(requested.tradingSymbol())
                        || !authoritative.exchange().equalsIgnoreCase(requested.exchange())
                        || authoritative.requestedMode() != requested.requestedMode()) {
                    throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,
                            "Manual subscription does not match the current verified live selection");
                }
            }
            reconcile(current);
            return;
        }
        List<SubscriptionRecord> existing = repository.findAllForReconciliation();
        int currentCount = existing.size();
        capacityManager.validateCapacity(targets.size(), currentCount);
        capacityManager.rebuildAllocationCounts(existing);

        Map<String, List<Long>> connectionToTokens = new HashMap<>();
        Map<SubscriptionMode, Map<String, List<Long>>> modeAndConnToTokens = new EnumMap<>(SubscriptionMode.class);
        List<SubscriptionRecord> records = new ArrayList<>(targets.size());

        for (SubscriptionTarget target : targets) {
            String assignedConn = resolveSafeConnectionId(capacityManager.allocateConnectionId(target));
            records.add(SubscriptionRecord.createInitial(target, assignedConn));
            connectionToTokens.computeIfAbsent(assignedConn, k -> new ArrayList<>()).add(target.instrumentToken());
            modeAndConnToTokens
                    .computeIfAbsent(target.requestedMode(), k -> new HashMap<>())
                    .computeIfAbsent(assignedConn, k -> new ArrayList<>())
                    .add(target.instrumentToken());
        }

        repository.upsertBatch(records);
        log.info("Manually registered {} new subscriptions in PENDING_ADD state", records.size());

        Set<Long> dispatchedTokens = new HashSet<>();
        for (Map.Entry<String, List<Long>> entry : connectionToTokens.entrySet()) {
            ConnectionIdentifier connId = new ConnectionIdentifier(entry.getKey());
            Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connId);

            if (activeConnOpt.isEmpty()) {
                log.warn("WebSocketConnection [{}] is not CONNECTED during manual subscribe; leaving {} records in PENDING_ADD.",
                        connId.value(), entry.getValue().size());
                continue;
            }

            WebSocketConnection conn = activeConnOpt.get();
            for (List<Long> batch : chunkList(entry.getValue(), 100)) {
                Set<Long> batchSet = new HashSet<>(batch);
                try {
                    webSocketClient.sendSubscribe(conn, batch);
                    repository.updateStatusBatch(
                            batchSet,
                            SubscriptionStatus.DISPATCHED,
                            "Manually dispatched to socket " + connId.value()
                    );
                    dispatchedTokens.addAll(batchSet);
                } catch (Exception e) {
                    log.error("Manual subscription dispatch failed on connection [{}]", connId.value(), e);
                    repository.updateStatusBatch(
                            batchSet,
                            SubscriptionStatus.FAILED,
                            "Manual socket dispatch failed: " + e.getMessage()
                    );
                }
            }
        }

        for (Map.Entry<SubscriptionMode, Map<String, List<Long>>> modeEntry : modeAndConnToTokens.entrySet()) {
            SubscriptionMode mode = modeEntry.getKey();
            for (Map.Entry<String, List<Long>> connEntry : modeEntry.getValue().entrySet()) {
                ConnectionIdentifier connId = new ConnectionIdentifier(connEntry.getKey());
                Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connId);
                if (activeConnOpt.isEmpty()) {
                    continue;
                }

                WebSocketConnection conn = activeConnOpt.get();
                List<Long> ready = connEntry.getValue().stream().filter(dispatchedTokens::contains).toList();
                for (List<Long> batch : chunkList(ready, 100)) {
                    try {
                        webSocketClient.sendSetMode(conn, mode.name(), batch);
                        repository.updateModeBatch(new HashSet<>(batch), mode);
                    } catch (Exception e) {
                        log.error("Failed to dispatch manual mode {} on connection [{}]", mode.name(), connId.value(), e);
                    }
                }
            }
        }
    }

    @Override
    @Transactional
    public void unsubscribeManual(Set<Long> instrumentTokens) {
        ownership.requireLiveWork();
        if (instrumentTokens == null || instrumentTokens.isEmpty()) {
            return;
        }
        Map<String, List<Long>> tokensByConnection = new TreeMap<>();
        for (Long token : instrumentTokens) {
            SubscriptionRecord record = repository.findByToken(token)
                    .orElseThrow(() -> new SubscriptionNotFoundException("No subscription found for token: " + token));
            if (record.allocatedConnectionId() == null) {
                throw new IllegalStateException("Cannot unsubscribe token without a recorded connection owner: " + token);
            }
            tokensByConnection.computeIfAbsent(record.allocatedConnectionId(), ignored -> new ArrayList<>()).add(token);
        }
        repository.updateStatusBatch(instrumentTokens, SubscriptionStatus.PENDING_REMOVE, "Manual unsubscribe requested");
        for (Map.Entry<String, List<Long>> entry : tokensByConnection.entrySet()) {
            ConnectionIdentifier connectionId = new ConnectionIdentifier(entry.getKey());
            Optional<WebSocketConnection> activeConnOpt = resolveConnectedSocket(connectionId);
            if (activeConnOpt.isPresent()) {
                WebSocketConnection conn = activeConnOpt.get();
                for (List<Long> batch : chunkList(entry.getValue(), 100)) {
                    Set<Long> batchSet = new HashSet<>(batch);
                    try {
                        webSocketClient.sendUnsubscribe(conn, batch);
                        repository.updateStatusBatch(batchSet, SubscriptionStatus.REMOVED, "Manually unsubscribed from socket");
                        batchSet.forEach(lastObservationPersisted::remove);
                        batchSet.forEach(ignored -> capacityManager.releaseConnectionSlot(connectionId.value()));
                    } catch (Exception e) {
                        log.error("Failed to dispatch manual unsubscription batch on connection [{}]", connectionId.value(), e);
                        repository.updateStatusBatch(batchSet, SubscriptionStatus.FAILED,
                                "Manual unsubscribe dispatch failed: " + e.getMessage());
                    }
                }
            } else {
                repository.updateStatusBatch(new HashSet<>(entry.getValue()), SubscriptionStatus.REMOVED,
                        "Manually evicted while owning socket offline");
                entry.getValue().forEach(lastObservationPersisted::remove);
                entry.getValue().forEach(ignored -> capacityManager.releaseConnectionSlot(connectionId.value()));
            }
        }
        log.info("Processed manual unsubscription for {} tokens", instrumentTokens.size());
    }

    /**
     * Finding #2 fix (live Kite acceptance testing, Section 10): this previously listened for a
     * bare {@code NormalizedTick} Spring application event that was never published anywhere in
     * the pipeline (dead listener -- {@code active_subscriptions.last_data_observed_at} and
     * {@code last_exchange_timestamp} never updated in production). The correct, already-wired
     * publication point is {@code MarketDataNormalizationServiceImpl}'s
     * {@code eventPublisher.publishEvent(enrichedEvent)} call, which only fires AFTER the tick
     * has passed {@code MarketDataQualityValidator} (quarantined/invalid ticks return early and
     * are never published) -- exactly matching the requirement that this observation timestamp
     * must only be updated from valid, correctly associated normalized ticks. Listening for
     * {@link EnrichedNormalizedEvent} (the same event {@link
     * com.marketdata.persistence.writer.PersistenceEventListener} already consumes) reuses the
     * existing event instead of introducing a new publish call site.
     */
    @EventListener
    public void onNormalizedMarketEvent(EnrichedNormalizedEvent event) {
        if (!ownership.acceptsLiveWork()) return;
        NormalizedTick tick = event != null ? event.tick() : null;
        if (tick != null) {
            Instant observedAt = tick.systemIngressTimestamp();
            Instant previous = lastObservationPersisted.get(tick.instrumentToken());
            if (previous != null && Duration.between(previous, observedAt).compareTo(OBSERVATION_PERSIST_INTERVAL) < 0) {
                return;
            }
            try {
                repository.recordObservation(tick.instrumentToken(), observedAt, tick.exchangeTimestamp());
                lastObservationPersisted.put(tick.instrumentToken(), observedAt);
            } catch (Exception e) {
                log.error("Failed to persist data-observation timestamp for instrument token {}",
                        tick.instrumentToken(), e);
            }
        }
    }

    @Override
    public List<SubscriptionRecord> getAllActiveSubscriptions() {
        return repository.findAllActive();
    }

    @Override
    public SubscriptionRecord getSubscriptionDetails(long instrumentToken) {
        return repository.findByToken(instrumentToken)
                .orElseThrow(() -> new SubscriptionNotFoundException("No subscription found for token: " + instrumentToken));
    }

    @Override
    public void restoreActiveSubscriptionsOnReconnect(String connectionId) {
        if (!ownership.acceptsLiveWork()) return;
        List<SubscriptionRecord> active = repository.findAllActive();
        String safeConn = resolveSafeConnectionId(connectionId);
        log.warn("CRITICAL RESTORE: Replaying {} subscriptions on connection: {}", active.size(), safeConn);

        try {
            ConnectionIdentifier identifier = new ConnectionIdentifier(safeConn);
            connectionManager.replayActiveSubscriptions(identifier);
        } catch (Exception e) {
            log.error("Failed to restore active subscriptions on reconnection for connectionId: {}", safeConn, e);
        }
    }

    private Optional<WebSocketConnection> resolveConnectedSocket(ConnectionIdentifier identifier) {
        if (!ownership.acceptsLiveWork()) return Optional.empty();
        Optional<WebSocketConnection> connOpt = connectionManager.getConnection(identifier);
        if (connOpt.isPresent()) {
            WebSocketConnection conn = connOpt.get();
            if (conn.getSocket() != null && conn.getState() == ConnectionState.CONNECTED) {
                return Optional.of(conn);
            }
        }
        return Optional.empty();
    }

    private String resolveSafeConnectionId(String candidate) {
        if (candidate == null || candidate.isBlank()) {
            throw new IllegalArgumentException("Connection allocator returned an empty connection ID");
        }
        return candidate;
    }

    private <T> List<List<T>> chunkList(List<T> list, int chunkSize) {
        List<List<T>> chunks = new ArrayList<>();
        for (int i = 0; i < list.size(); i += chunkSize) {
            chunks.add(list.subList(i, Math.min(list.size(), i + chunkSize)));
        }
        return chunks;
    }
}