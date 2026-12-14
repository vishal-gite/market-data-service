package com.marketdata.subscription.controller;

import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class RestrictedLiveScopeController {
    private final RestrictedLiveUniverse universe;
    private final LiveGatewayOwnership ownership;

    RestrictedLiveScopeController(RestrictedLiveUniverse universe, LiveGatewayOwnership ownership) {
        this.universe = universe;
        this.ownership = ownership;
    }

    record LiveScope(boolean gateway, boolean restricted, String manifestSha256,
                     String deploymentPolicy) {}

    @GetMapping("/api/v1/subscriptions/live-scope")
    LiveScope read() {
        return new LiveScope(ownership.acceptsLiveWork(), universe.enabled(), universe.manifestSha256(), universe.deploymentPolicy().name());
    }
}
