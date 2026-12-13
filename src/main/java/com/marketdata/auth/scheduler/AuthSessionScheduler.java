package com.marketdata.auth.scheduler;

import com.marketdata.auth.model.AuthStatus;
import com.marketdata.auth.service.KiteAuthService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "marketdata.live", name = "role", havingValue = "GATEWAY", matchIfMissing = true)
public class AuthSessionScheduler {

    private static final Logger log = LoggerFactory.getLogger(AuthSessionScheduler.class);

    private final KiteAuthService authService;

    public AuthSessionScheduler(KiteAuthService authService) {
        this.authService = authService;
    }

    /**
     * Morning Pre-Market Check: Runs daily at 08:30 AM IST (Monday to Friday)
     * Cron expression: 0 30 8 * * MON-FRI in Asia/Kolkata timezone
     */
    @Scheduled(cron = "0 30 8 * * MON-FRI", zone = "Asia/Kolkata")
    public void runPreMarketAuthVerification() {
        log.info("Running pre-market Kite session readiness probe...");
        AuthStatus status = authService.validateCurrentSession();

        if (status == AuthStatus.ACTIVE) {
            log.info("PRE-MARKET AUTH CHECK PASSED: Active session available for trading day.");
        } else {
            log.error("CRITICAL ALERT: PRE-MARKET AUTH CHECK FAILED! Status: {}. Action required: Manual re-login needed at /api/v1/auth/kite/login", status);
        }
    }

    /**
     * Periodic Session Liveness Probe: Runs every 15 minutes during active market hours (09:00 AM - 03:45 PM IST)
     */
    @Scheduled(cron = "0 0/15 9-15 * * MON-FRI", zone = "Asia/Kolkata")
    public void runIntradaySessionCheck() {
        AuthStatus status = authService.validateCurrentSession();
        if (status != AuthStatus.ACTIVE) {
            log.error("INTRADAY HEALTH WARNING: Kite session is no longer active! Status: {}", status);
        }
    }
}