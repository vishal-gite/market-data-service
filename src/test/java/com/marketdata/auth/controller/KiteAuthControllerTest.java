package com.marketdata.auth.controller;

import com.marketdata.auth.model.AuthStatus;
import com.marketdata.auth.service.AuthSessionDetails;
import com.marketdata.auth.service.KiteAuthService;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KiteAuthControllerTest {

    @Test
    void statusResponseIncludesPersistedSessionIdentityAndExpiry() {
        KiteAuthService authService = mock(KiteAuthService.class);
        Instant expiresAt = Instant.parse("2026-11-09T00:30:00Z");
        when(authService.getCurrentSessionDetails()).thenReturn(
                new AuthSessionDetails(AuthStatus.ACTIVE, "test-user", expiresAt)
        );

        ResponseEntity<com.marketdata.auth.controller.dto.AuthStatusResponse> response =
                new KiteAuthController(authService).getStatus();

        assertEquals(AuthStatus.ACTIVE, response.getBody().status());
        assertEquals("test-user", response.getBody().userId());
        assertEquals(expiresAt, response.getBody().expiresAt());
        assertEquals(true, response.getBody().isHealthy());
    }
}
