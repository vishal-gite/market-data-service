package com.marketdata.auth.controller;

import com.marketdata.auth.controller.dto.AuthStatusResponse;
import com.marketdata.auth.controller.dto.LoginUrlResponse;
import com.marketdata.auth.model.AuthSession;
import com.marketdata.auth.model.AuthStatus;
import com.marketdata.auth.service.AuthSessionDetails;
import com.marketdata.auth.service.KiteAuthService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.view.RedirectView;

@RestController
@RequestMapping("/api/v1/auth/kite")
public class KiteAuthController {

    private final KiteAuthService authService;

    public KiteAuthController(KiteAuthService authService) {
        this.authService = authService;
    }

    /**
     * Initiates login flow: Redirects operator or browser directly to Zerodha login screen.
     */
    @GetMapping("/login")
    public RedirectView redirectToLogin() {
        String loginUrl = authService.generateLoginUrl();
        return new RedirectView(loginUrl);
    }

    /**
     * Returns the login URL as JSON for headless UI / Admin dashboards.
     */
    @GetMapping("/login-url")
    public ResponseEntity<LoginUrlResponse> getLoginUrl() {
        String loginUrl = authService.generateLoginUrl();
        return ResponseEntity.ok(new LoginUrlResponse(loginUrl, "Redirect to this URL to authenticate with Kite"));
    }

    /**
     * Kite Redirect Target: Handles broker callback post 2FA/TOTP authentication.
     */
    @GetMapping("/callback")
    public ResponseEntity<AuthStatusResponse> handleCallback(
            @RequestParam(name = "request_token", required = false) String requestToken,
            @RequestParam(name = "status", required = false) String status,
            @RequestParam(name = "action", required = false) String action
    ) {
        AuthSession session = authService.processCallback(requestToken, status, action);
        return ResponseEntity.ok(new AuthStatusResponse(
                session.provider(),
                session.status(),
                session.userId(),
                session.expiresAt(),
                true
        ));
    }

    /**
     * Checks current session readiness without hitting broker APIs.
     */
    @GetMapping("/status")
    public ResponseEntity<AuthStatusResponse> getStatus() {
        AuthSessionDetails session = authService.getCurrentSessionDetails();
        AuthStatus status = session.status();
        return ResponseEntity.ok(new AuthStatusResponse(
                "ZERODHA_KITE",
                status,
                session.userId(),
                session.expiresAt(),
                status == AuthStatus.ACTIVE
        ));
    }

    /**
     * Explicit session revocation endpoint.
     */
    @PostMapping("/revoke")
    public ResponseEntity<Void> revokeSession() {
        authService.revokeSession();
        return ResponseEntity.noContent().build();
    }
}