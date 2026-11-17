package com.marketdata.subscription.controller;

import com.marketdata.subscription.controller.dto.ManualSubscriptionRequest;
import com.marketdata.subscription.controller.dto.SubscriptionDetailResponse;
import com.marketdata.subscription.controller.dto.SubscriptionSummaryResponse;
import com.marketdata.subscription.model.SubscriptionPriority;
import com.marketdata.subscription.model.SubscriptionRecord;
import com.marketdata.subscription.model.SubscriptionTarget;
import com.marketdata.subscription.service.SubscriptionService;
import com.marketdata.config.application.ApplicationProperties;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/v1/subscriptions")
public class SubscriptionController {

    private final SubscriptionService subscriptionService;
    private final ApplicationProperties properties;

    public SubscriptionController(SubscriptionService subscriptionService, ApplicationProperties properties) {
        this.subscriptionService = subscriptionService;
        this.properties = properties;
    }

    @GetMapping
    public ResponseEntity<List<SubscriptionDetailResponse>> getAllActive() {
        List<SubscriptionRecord> records = subscriptionService.getAllActiveSubscriptions();
        List<SubscriptionDetailResponse> response = records.stream()
                .map(this::toResponse)
                .toList();
        return ResponseEntity.ok(response);
    }

    @GetMapping("/summary")
    public ResponseEntity<SubscriptionSummaryResponse> getSummary() {
        List<SubscriptionRecord> active = subscriptionService.getAllActiveSubscriptions();

        Map<String, Long> byMode = active.stream()
                .collect(Collectors.groupingBy(r -> r.currentMode() == null ? "UNKNOWN" : r.currentMode().name(),
                        Collectors.counting()));

        Map<String, Long> byExchange = active.stream()
                .collect(Collectors.groupingBy(SubscriptionRecord::exchange, Collectors.counting()));

        int total = active.size();
        int max = properties.provider().kite().maxTokensPerConnection()
                * properties.provider().kite().maxWebsocketConnections();
        double util = ((double) total / max) * 100.0;

        return ResponseEntity.ok(new SubscriptionSummaryResponse(total, max, util, byMode, byExchange));
    }

    @GetMapping("/{token}")
    public ResponseEntity<SubscriptionDetailResponse> getByToken(@PathVariable long token) {
        SubscriptionRecord record = subscriptionService.getSubscriptionDetails(token);
        return ResponseEntity.ok(toResponse(record));
    }

    @PostMapping("/manual")
    public ResponseEntity<Void> subscribeManual(@RequestBody @Valid List<ManualSubscriptionRequest> requests) {
        Set<SubscriptionTarget> targets = requests.stream()
                .map(req -> new SubscriptionTarget(
                        req.instrumentToken(),
                        req.tradingSymbol(),
                        req.exchange(),
                        req.mode(),
                        req.priority() != null ? req.priority() : SubscriptionPriority.MANUAL_AD_HOC,
                        "MANUAL_API_USER"
                ))
                .collect(Collectors.toSet());

        subscriptionService.subscribeManual(targets);
        return ResponseEntity.accepted().build();
    }

    @DeleteMapping("/manual")
    public ResponseEntity<Void> unsubscribeManual(@RequestBody Set<Long> instrumentTokens) {
        subscriptionService.unsubscribeManual(instrumentTokens);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/reconcile")
    public ResponseEntity<Void> forceReconcile() {
        subscriptionService.executeReconciliation();
        return ResponseEntity.accepted().build();
    }

    private SubscriptionDetailResponse toResponse(SubscriptionRecord r) {
        return new SubscriptionDetailResponse(
                r.id(),
                r.instrumentToken(),
                r.tradingSymbol(),
                r.exchange(),
                r.currentMode(),
                r.status(),
                r.allocatedConnectionId(),
                r.subscribedAt(),
                r.lastUpdatedAt()
        );
    }
}