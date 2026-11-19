package com.marketdata.auth.service;

import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DhanAuthServiceImplTest {

    @Test
    void exposesConfiguredStaticCredentials() {
        DhanAuthServiceImpl service = new DhanAuthServiceImpl(DhanTestProperties.liveEnabled());

        assertEquals("token-abc", service.getAccessToken().orElseThrow());
        assertEquals("1000000001", service.getClientId().orElseThrow());
        assertTrue(service.hasUsableCredentials());
        assertEquals(0, service.rejectionReasonCode());
    }

    @Test
    void blankOrWhitespaceCredentialsAreUnusable() {
        assertFalse(new DhanAuthServiceImpl(HistoricalTestProperties.create()).hasUsableCredentials());
        DhanAuthServiceImpl whitespace = new DhanAuthServiceImpl(DhanTestProperties.with(
                DhanTestProperties.liveDhan("tok en", "1000000001", 5, 5000, "QUOTE")));
        assertTrue(whitespace.getAccessToken().isEmpty());
        assertFalse(whitespace.hasUsableCredentials());
    }

    @Test
    void rejectedTokenIsWithheldUntilRestart() {
        DhanAuthServiceImpl service = new DhanAuthServiceImpl(DhanTestProperties.liveEnabled());

        service.markCredentialsRejected(807);

        assertTrue(service.getAccessToken().isEmpty());
        assertFalse(service.hasUsableCredentials());
        assertEquals(807, service.rejectionReasonCode());
    }
}
