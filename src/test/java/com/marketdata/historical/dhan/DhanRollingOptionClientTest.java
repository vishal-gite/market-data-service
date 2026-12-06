package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpirySeries;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.dhan.rollingoption.RollingOptionSeriesRequest;
import com.marketdata.instrument.model.OptionType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Fixture-based tests for {@link DhanRollingOptionClient}. No live Dhan credentials/docs were
 * available to verify the response shape (see the client's class javadoc); these tests instead
 * pin down this client's own parsing/validation contract against the shape it was implemented
 * for, so any future correction of the actual wire format has an explicit regression harness to
 * update.
 */
class DhanRollingOptionClientTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Instant FROM = Instant.parse("2024-01-02T00:00:00Z");
    private static final Instant TO = Instant.parse("2024-01-03T00:00:00Z");

    private DhanHistoricalHttpTransport transport;
    private SimpleMeterRegistry meters;
    private DhanRollingOptionClient client;

    @BeforeEach
    void setUp() {
        transport = mock(DhanHistoricalHttpTransport.class);
        meters = new SimpleMeterRegistry();
        client = new DhanRollingOptionClient(properties(true), transport, meters);
    }

    private static ApplicationProperties properties(boolean rollingOptionEnabled) {
        ApplicationProperties base = HistoricalTestProperties.create();
        return new ApplicationProperties(
                new ApplicationProperties.Provider("dhan", base.provider().kite(),
                        new ApplicationProperties.Dhan(true, "test-token", "SECOND", "UNIX_1970",
                                "EXCLUSIVE", "Asia/Kolkata", 3,
                                false, "", "", 0, 0, "", "", rollingOptionEnabled)),
                base.ingestion(), base.buffer(), base.health(), base.historical());
    }

    private RollingOptionSeriesRequest request() {
        return new RollingOptionSeriesRequest("13", "NSE_FNO", RollingOptionExpirySeries.CURRENT_WEEK,
                0, OptionType.CE, FROM, TO, "5minute");
    }

    @Test
    void throwsWhenRollingOptionFeatureIsDisabled() {
        DhanRollingOptionClient disabled = new DhanRollingOptionClient(properties(false), transport, meters);
        assertThrows(HistoricalClientException.class, () -> disabled.fetchSeries(request()));
        verifyNoInteractions(transport);
    }

    @Test
    void mapsAValidRollingOptionResponse() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600, 1704153900],
                  "open": [120.5, 122.0],
                  "high": [125.0, 124.0],
                  "low": [119.0, 121.0],
                  "close": [122.0, 123.5],
                  "volume": [1000, 1500],
                  "open_interest": [50000, 51000],
                  "strike": [21500, 21500],
                  "expiry": ["2024-01-04", "2024-01-04"],
                  "underlying_price": [21498.3, 21505.1],
                  "implied_volatility": [14.2, 14.5]
                }
                """);
        when(transport.post(eq("/v2/charts/rollingoption"), eq("test-token"), any())).thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(request());

        assertEquals(2, observations.size());
        RollingOptionObservation first = observations.get(0);
        assertEquals("13", first.underlyingSecurityId());
        assertEquals(RollingOptionExpirySeries.CURRENT_WEEK, first.expirySeries());
        assertEquals(OptionType.CE, first.optionType());
        assertEquals(0, first.atmOffset());
        assertEquals(Instant.ofEpochSecond(1704153600L), first.observationTime());
        assertEquals(new BigDecimal("120.5"), first.open());
        assertEquals(50000L, first.openInterest());
        assertEquals(new BigDecimal("21500"), first.actualStrike());
        assertEquals(LocalDate.parse("2024-01-04"), first.actualExpiry());
        assertEquals(new BigDecimal("21498.3"), first.underlyingSpot());
        assertEquals(new BigDecimal("14.2"), first.impliedVolatility());
        assertEquals("DHAN", first.sourceProvider());
    }

    @Test
    void toleratesMissingImpliedVolatility() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600],
                  "open": [120.5],
                  "high": [125.0],
                  "low": [119.0],
                  "close": [122.0],
                  "volume": [1000],
                  "open_interest": [50000],
                  "strike": [21500],
                  "expiry": ["2024-01-04"],
                  "underlying_price": [21498.3]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(request());

        assertNull(observations.get(0).impliedVolatility());
    }

    @Test
    void rejectsResponseWithInconsistentArrayLengths() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600, 1704153900],
                  "open": [120.5],
                  "high": [125.0, 124.0],
                  "low": [119.0, 121.0],
                  "close": [122.0, 123.5],
                  "volume": [1000, 1500],
                  "open_interest": [50000, 51000],
                  "strike": [21500, 21500],
                  "expiry": ["2024-01-04", "2024-01-04"],
                  "underlying_price": [21498.3, 21505.1]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(request()));
    }

    @Test
    void rejectsOutOfOrderTimestamps() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153900, 1704153600],
                  "open": [120.5, 122.0],
                  "high": [125.0, 124.0],
                  "low": [119.0, 121.0],
                  "close": [122.0, 123.5],
                  "volume": [1000, 1500],
                  "open_interest": [50000, 51000],
                  "strike": [21500, 21500],
                  "expiry": ["2024-01-04", "2024-01-04"],
                  "underlying_price": [21498.3, 21505.1]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(request()));
    }

    @Test
    void retriesOnRetryableHttpFailureThenSucceeds() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600],
                  "open": [120.5],
                  "high": [125.0],
                  "low": [119.0],
                  "close": [122.0],
                  "volume": [1000],
                  "open_interest": [50000],
                  "strike": [21500],
                  "expiry": ["2024-01-04"],
                  "underlying_price": [21498.3]
                }
                """);
        when(transport.post(anyString(), anyString(), any()))
                .thenThrow(new DhanHttpException(503, true))
                .thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(request());

        assertEquals(1, observations.size());
        verify(transport, times(2)).post(anyString(), anyString(), any());
    }

    @Test
    void wrapsNonRetryableHttpFailure() {
        when(transport.post(anyString(), anyString(), any())).thenThrow(new DhanHttpException(400, false));

        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(request()));
        verify(transport, times(1)).post(anyString(), anyString(), any());
    }
}
