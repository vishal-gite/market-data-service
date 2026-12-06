package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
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
 * Fixture-based tests for {@link DhanRollingOptionClient}. The request body built by this
 * client is verified against the official {@code dhanhq} Python SDK (see the client's class
 * javadoc); the response shape remains an unverified best-effort inference, so these tests pin
 * down this client's own parsing/validation contract against the shape it was implemented for,
 * giving any future correction of the actual wire format an explicit regression harness to
 * update.
 */
class DhanRollingOptionClientTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final LocalDate FROM = LocalDate.parse("2024-01-02");
    private static final LocalDate TO = LocalDate.parse("2024-01-03");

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
        return request(List.of(RollingOptionDataField.OPEN, RollingOptionDataField.HIGH,
                RollingOptionDataField.LOW, RollingOptionDataField.CLOSE, RollingOptionDataField.VOLUME,
                RollingOptionDataField.OI, RollingOptionDataField.STRIKE, RollingOptionDataField.SPOT,
                RollingOptionDataField.IV));
    }

    private RollingOptionSeriesRequest request(List<RollingOptionDataField> requiredData) {
        return new RollingOptionSeriesRequest("13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK,
                0, "ATM", OptionType.CE, requiredData, FROM, TO, 5);
    }

    @Test
    void throwsWhenRollingOptionFeatureIsDisabled() {
        DhanRollingOptionClient disabled = new DhanRollingOptionClient(properties(false), transport, meters);
        assertThrows(HistoricalClientException.class, () -> disabled.fetchSeries(request()));
        verifyNoInteractions(transport);
    }

    @Test
    void buildsRequestBodyMatchingTheVerifiedDhanSchema() {
        JsonNode response = emptyResponse();
        when(transport.post(eq("/v2/charts/rollingoption"), eq("test-token"), any())).thenReturn(response);

        client.fetchSeries(request());

        @SuppressWarnings("unchecked")
        var bodyCaptor = org.mockito.ArgumentCaptor.forClass(java.util.Map.class);
        verify(transport).post(eq("/v2/charts/rollingoption"), eq("test-token"), bodyCaptor.capture());
        var body = bodyCaptor.getValue();
        assertEquals("13", body.get("securityId"));
        assertEquals("NSE_FNO", body.get("exchangeSegment"));
        assertEquals("OPTIDX", body.get("instrument"));
        assertEquals("WEEK", body.get("expiryFlag"));
        assertEquals(0, body.get("expiryCode"));
        assertEquals("ATM", body.get("strike"));
        assertEquals("CALL", body.get("drvOptionType"));
        assertEquals("2024-01-02", body.get("fromDate"));
        assertEquals("2024-01-03", body.get("toDate"));
        assertEquals(5, body.get("interval"));
        assertEquals(List.of("open", "high", "low", "close", "volume", "oi", "strike", "spot", "iv"),
                body.get("requiredData"));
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
                  "oi": [50000, 51000],
                  "strike": [21500, 21500],
                  "spot": [21498.3, 21505.1],
                  "iv": [14.2, 14.5]
                }
                """);
        when(transport.post(eq("/v2/charts/rollingoption"), eq("test-token"), any())).thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(request());

        assertEquals(2, observations.size());
        RollingOptionObservation first = observations.get(0);
        assertEquals("13", first.underlyingSecurityId());
        assertEquals(RollingOptionExpiryFlag.WEEK, first.expiryFlag());
        assertEquals(OptionType.CE, first.optionType());
        assertEquals("ATM", first.strike());
        assertEquals(Instant.ofEpochSecond(1704153600L), first.observationTime());
        assertEquals(new BigDecimal("120.5"), first.open());
        assertEquals(50000L, first.openInterest());
        assertEquals(new BigDecimal("21500"), first.actualStrike());
        assertEquals(new BigDecimal("21498.3"), first.underlyingSpot());
        assertEquals(new BigDecimal("14.2"), first.impliedVolatility());
        assertEquals("DHAN", first.sourceProvider());
    }

    @Test
    void onlyPopulatesFieldsThatWereActuallyRequested() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600],
                  "open": [120.5],
                  "close": [122.0]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(
                request(List.of(RollingOptionDataField.OPEN, RollingOptionDataField.CLOSE)));

        RollingOptionObservation observation = observations.get(0);
        assertEquals(new BigDecimal("120.5"), observation.open());
        assertEquals(new BigDecimal("122.0"), observation.close());
        assertNull(observation.high());
        assertNull(observation.low());
        assertNull(observation.volume());
        assertNull(observation.openInterest());
        assertNull(observation.actualStrike());
        assertNull(observation.underlyingSpot());
        assertNull(observation.impliedVolatility());
    }

    @Test
    void rejectsResponseMissingAnArrayThatWasActuallyRequested() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600, 1704153900],
                  "open": [120.5]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        assertThrows(HistoricalClientException.class,
                () -> client.fetchSeries(request(List.of(RollingOptionDataField.OPEN))));
    }

    @Test
    void rejectsOutOfOrderTimestamps() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153900, 1704153600],
                  "open": [120.5, 122.0]
                }
                """);
        when(transport.post(anyString(), anyString(), any())).thenReturn(response);

        assertThrows(HistoricalClientException.class,
                () -> client.fetchSeries(request(List.of(RollingOptionDataField.OPEN))));
    }

    @Test
    void retriesOnRetryableHttpFailureThenSucceeds() throws Exception {
        JsonNode response = JSON.readTree("""
                {
                  "timestamp": [1704153600],
                  "open": [120.5]
                }
                """);
        when(transport.post(anyString(), anyString(), any()))
                .thenThrow(new DhanHttpException(503, true))
                .thenReturn(response);

        List<RollingOptionObservation> observations = client.fetchSeries(
                request(List.of(RollingOptionDataField.OPEN)));

        assertEquals(1, observations.size());
        verify(transport, times(2)).post(anyString(), anyString(), any());
    }

    @Test
    void wrapsNonRetryableHttpFailure() {
        when(transport.post(anyString(), anyString(), any())).thenThrow(new DhanHttpException(400, false));

        assertThrows(HistoricalClientException.class, () -> client.fetchSeries(request()));
        verify(transport, times(1)).post(anyString(), anyString(), any());
    }

    private JsonNode emptyResponse() {
        try {
            return JSON.readTree("""
                    {
                      "timestamp": [],
                      "open": [],
                      "high": [],
                      "low": [],
                      "close": [],
                      "volume": [],
                      "oi": [],
                      "strike": [],
                      "spot": [],
                      "iv": []
                    }
                    """);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
