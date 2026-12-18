package com.marketdata.connectivity.session;

import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class BrokerSessionStatusController {
    private final BrokerSessionClient sessions;

    BrokerSessionStatusController(BrokerSessionClient sessions) {
        this.sessions = sessions;
    }

    @GetMapping("/api/v1/broker-session/kite/status")
    ResponseEntity<BrokerSessionClient.Status> status() {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(sessions.status());
    }
}
