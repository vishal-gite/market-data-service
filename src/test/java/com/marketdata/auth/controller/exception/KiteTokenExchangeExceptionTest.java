package com.marketdata.auth.controller.exception;

import com.zerodhatech.kiteconnect.kitehttp.exceptions.TokenException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class KiteTokenExchangeExceptionTest {

    @Test
    void preservesSdkMessageAndStatusAndRedactsSensitiveValues() {
        String apiKey = "api-key-value";
        String apiSecret = "api-secret-value";
        String requestToken = "request-token-value";
        TokenException sdkException = new TokenException(
                "Invalid checksum for request_token=" + requestToken + " api_key=" + apiKey,
                403
        );

        assertNull(sdkException.getMessage());

        KiteTokenExchangeException exception = KiteTokenExchangeException.from(
                sdkException,
                apiKey,
                apiSecret,
                requestToken
        );

        assertEquals("CHECKSUM_FAILURE", exception.category());
        assertEquals("TokenException", exception.errorType());
        assertEquals(403, exception.upstreamStatus());
        assertEquals(
                "Invalid checksum for request_token=[REDACTED] api_key=[REDACTED]",
                exception.diagnosticMessage()
        );
        assertSame(sdkException, exception.getCause());
    }
}
