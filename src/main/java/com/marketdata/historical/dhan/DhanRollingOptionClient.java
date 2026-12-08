package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionDataField;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.dhan.rollingoption.RollingOptionSeriesRequest;
import com.marketdata.instrument.model.OptionType;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Client for Dhan's ATM-relative rolling-option historical series endpoint
 * ({@code POST /v2/charts/rollingoption}, the official Python SDK's {@code expired_options_data()}).
 *
 * <p><strong>Verification status:</strong> the <em>request</em> body shape implemented here
 * (field names {@code securityId}/{@code exchangeSegment}/{@code instrument}/{@code expiryFlag}/
 * {@code expiryCode}/{@code strike}/{@code drvOptionType}/{@code requiredData}/{@code fromDate}/
 * {@code toDate}/{@code interval}) is <strong>verified</strong> against the official
 * {@code dhanhq} Python SDK source (dhan-oss/DhanHQ-py, {@code src/dhanhq/_historical_data.py},
 * method {@code expired_options_data}, fetched from GitHub raw content during the provider-doc
 * verification audit) -- not guessed. An earlier revision of this client implemented a purely
 * speculative request shape that did not match the real API; see git history for the
 * correction.
 *
 * <p>The <em>response</em> shape remains <strong>unverified</strong>: the Python SDK itself
 * returns the raw response JSON without parsing it, so there is no accessible authoritative
 * source for the exact response field names. This client's response parsing is a best-effort
 * inference that reuses the parallel-array convention and {@code timestamp} field name already
 * confirmed for Dhan's sibling historical endpoints ({@link DhanHistoricalClient}), and reads
 * each requested data array under the same short name used in the request's {@code requiredData}
 * (e.g. {@code "oi"}, not {@code "open_interest"}). Do not enable in any environment
 * (controlled by {@code marketdata.provider.dhan.rolling-option-enabled}) until the response
 * shape has been confirmed against a real Dhan sandbox response.
 *
 * <p>Deliberately does <em>not</em> implement {@code HistoricalMarketDataProvider}: a rolling
 * series is not an exact-contract candle series (see {@link RollingOptionObservation}'s
 * javadoc), so it must not be reachable through the canonical-instrument historical-candle path.
 */
@Component
@ConditionalOnProperty(name = "marketdata.provider.dhan.rolling-option-enabled", havingValue = "true")
public class DhanRollingOptionClient {
    private static final String ROLLING_OPTION_ENDPOINT = "/v2/charts/rollingoption";
    private static final int MAX_RETRIES = 2;
    private static final Instant EPOCH_1980 = Instant.parse("1980-01-01T00:00:00Z");
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private final ApplicationProperties properties;
    private final DhanHistoricalHttpTransport transport;
    private final DhanRequestRateLimiter requestLimiter;
    private final MeterRegistry meters;
    private final ApplicationProperties.TimestampUnit timestampUnit;
    private final Instant timestampEpoch;

    /**
     * Test/legacy convenience constructor: builds its own private rate limiter. Production
     * wiring uses the {@link #DhanRollingOptionClient(ApplicationProperties,
     * DhanHistoricalHttpTransport, DhanRequestRateLimiter, MeterRegistry)} overload below so
     * this client shares the same Dhan request budget with {@link DhanHistoricalClient}
     * (Batch 4 / Task 2.5).
     */
    public DhanRollingOptionClient(
            ApplicationProperties properties,
            DhanHistoricalHttpTransport transport,
            MeterRegistry meters
    ) {
        this(properties, transport, new DhanRequestRateLimiter(properties), meters);
    }

    @org.springframework.beans.factory.annotation.Autowired
    public DhanRollingOptionClient(
            ApplicationProperties properties,
            DhanHistoricalHttpTransport transport,
            DhanRequestRateLimiter requestLimiter,
            MeterRegistry meters
    ) {
        this.properties = properties;
        this.transport = transport;
        this.meters = meters;
        this.requestLimiter = requestLimiter;
        this.timestampUnit = ApplicationProperties.TimestampUnit.valueOf(
                properties.provider().dhan().timestampUnit().trim().toUpperCase(Locale.ROOT));
        this.timestampEpoch = switch (ApplicationProperties.TimestampEpoch.valueOf(
                properties.provider().dhan().timestampEpoch().trim().toUpperCase(Locale.ROOT))) {
            case UNIX_1970 -> Instant.EPOCH;
            case EPOCH_1980 -> EPOCH_1980;
        };
    }

    public List<RollingOptionObservation> fetchSeries(RollingOptionSeriesRequest request) {
        if (request == null) {
            throw new HistoricalClientException("Dhan rolling-option request is required");
        }
        if (!properties.historical().enabled() || !properties.provider().dhan().enabled()
                || !properties.provider().dhan().rollingOptionEnabled()) {
            throw new HistoricalClientException("Dhan rolling-option historical data is disabled");
        }
        Map<String, Object> body = requestBody(request);
        long started = System.nanoTime();
        try {
            JsonNode response = postWithRetry(body);
            if (response == null) throw new HistoricalClientException("Dhan rolling-option response was empty");
            List<RollingOptionObservation> observations = mapResponse(request, response);
            meters.counter("historical.provider.requests", "provider", "dhan-rolling-option", "outcome", "success")
                    .increment();
            recordLatency("success", started);
            return observations;
        } catch (RuntimeException failure) {
            meters.counter("historical.provider.requests", "provider", "dhan-rolling-option", "outcome", "failure")
                    .increment();
            recordLatency("failure", started);
            throw failure;
        }
    }

    private Map<String, Object> requestBody(RollingOptionSeriesRequest request) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("securityId", request.underlyingSecurityId());
        body.put("exchangeSegment", request.exchangeSegment());
        body.put("instrument", request.instrumentType());
        body.put("expiryFlag", request.expiryFlag().name());
        body.put("expiryCode", request.expiryCode());
        body.put("strike", request.strike());
        body.put("drvOptionType", request.optionType() == OptionType.CE ? "CALL" : "PUT");
        body.put("requiredData", request.requiredData().stream().map(RollingOptionDataField::wireName).toList());
        body.put("fromDate", request.fromDate().format(DATE_FORMAT));
        body.put("toDate", request.toDate().format(DATE_FORMAT));
        body.put("interval", request.intervalMinutes());
        return body;
    }

    private JsonNode postWithRetry(Map<String, Object> body) {
        for (int attempt = 0; ; attempt++) {
            long started = System.nanoTime();
            requestLimiter.acquire();
            try {
                return transport.post(ROLLING_OPTION_ENDPOINT, properties.provider().dhan().accessToken(), body);
            } catch (DhanHttpException failure) {
                if (failure.retryable() && attempt < MAX_RETRIES) {
                    meters.counter("historical.provider.requests", "provider", "dhan-rolling-option", "outcome", "retry")
                            .increment();
                    recordLatency("retry", started);
                    pauseBeforeRetry(attempt);
                    continue;
                }
                if (failure.statusCode() == 429) {
                    throw new HistoricalClientException("Dhan rolling-option request rate limited", failure, true);
                }
                throw new HistoricalClientException("Dhan rolling-option request failed (HTTP "
                        + (failure.statusCode() == 0 ? "network" : failure.statusCode()) + ")", failure,
                        failure.retryable());
            } finally {
                requestLimiter.release();
            }
        }
    }

    private void pauseBeforeRetry(int attempt) {
        try {
            TimeUnit.MILLISECONDS.sleep(100L * (attempt + 1));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new HistoricalClientException("Interrupted before Dhan rolling-option retry", interrupted, true);
        }
    }

    private void recordLatency(String outcome, long started) {
        Timer.builder("historical.provider.request.latency")
                .tag("provider", "dhan-rolling-option")
                .tag("outcome", outcome)
                .register(meters)
                .record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    }

    private List<RollingOptionObservation> mapResponse(RollingOptionSeriesRequest request, JsonNode response) {
        JsonNode timestamps = requiredArray(response, "timestamp");
        int size = timestamps.size();
        Set<RollingOptionDataField> requested = EnumSet.copyOf(request.requiredData());

        JsonNode opens = optionalArray(response, requested, RollingOptionDataField.OPEN, size);
        JsonNode highs = optionalArray(response, requested, RollingOptionDataField.HIGH, size);
        JsonNode lows = optionalArray(response, requested, RollingOptionDataField.LOW, size);
        JsonNode closes = optionalArray(response, requested, RollingOptionDataField.CLOSE, size);
        JsonNode volumes = optionalArray(response, requested, RollingOptionDataField.VOLUME, size);
        JsonNode openInterests = optionalArray(response, requested, RollingOptionDataField.OI, size);
        JsonNode strikes = optionalArray(response, requested, RollingOptionDataField.STRIKE, size);
        JsonNode spots = optionalArray(response, requested, RollingOptionDataField.SPOT, size);
        JsonNode ivs = optionalArray(response, requested, RollingOptionDataField.IV, size);

        List<RollingOptionObservation> observations = new ArrayList<>(size);
        Instant previous = null;
        for (int i = 0; i < size; i++) {
            Instant observationTime = parseTimestamp(timestamps.get(i));
            if (previous != null && !observationTime.isAfter(previous)) {
                throw new HistoricalClientException(
                        "Dhan rolling-option response timestamps are duplicated or out of order");
            }
            previous = observationTime;
            observations.add(new RollingOptionObservation(
                    request.underlyingSecurityId(),
                    request.exchangeSegment(),
                    request.instrumentType(),
                    request.expiryFlag(),
                    request.expiryCode(),
                    request.strike(),
                    request.optionType(),
                    observationTime,
                    optionalPrice(opens, i, "open"),
                    optionalPrice(highs, i, "high"),
                    optionalPrice(lows, i, "low"),
                    optionalPrice(closes, i, "close"),
                    optionalNonnegativeLong(volumes, i, "volume"),
                    optionalNonnegativeLong(openInterests, i, "oi"),
                    optionalPrice(strikes, i, "strike"),
                    optionalPrice(spots, i, "spot"),
                    optionalPrice(ivs, i, "iv"),
                    "DHAN"));
        }
        return observations;
    }

    private JsonNode requiredArray(JsonNode response, String field) {
        JsonNode node = response.get(field);
        if (node == null || !node.isArray()) {
            throw new HistoricalClientException("Dhan rolling-option response is missing array: " + field);
        }
        return node;
    }

    private JsonNode optionalArray(
            JsonNode response, Set<RollingOptionDataField> requested, RollingOptionDataField field, int expectedSize
    ) {
        if (!requested.contains(field)) {
            return null;
        }
        JsonNode node = response.get(field.wireName());
        if (node == null || !node.isArray() || node.size() != expectedSize) {
            throw new HistoricalClientException(
                    "Dhan rolling-option response is missing or has a mismatched-length array for requested field: "
                            + field.wireName());
        }
        return node;
    }

    private Instant parseTimestamp(JsonNode node) {
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new HistoricalClientException("Dhan rolling-option response contains an invalid epoch timestamp");
        }
        try {
            return timestampUnit == ApplicationProperties.TimestampUnit.SECOND
                    ? timestampEpoch.plusSeconds(node.longValue()) : timestampEpoch.plusMillis(node.longValue());
        } catch (RuntimeException invalidTimestamp) {
            throw new HistoricalClientException(
                    "Dhan rolling-option response contains an out-of-range timestamp", invalidTimestamp);
        }
    }

    private BigDecimal optionalPrice(JsonNode array, int index, String field) {
        if (array == null) {
            return null;
        }
        JsonNode node = array.get(index);
        if (node == null || !node.isNumber()) {
            throw new HistoricalClientException("Dhan rolling-option response contains a non-numeric " + field);
        }
        BigDecimal value = node.decimalValue();
        if (value.signum() < 0) {
            throw new HistoricalClientException("Dhan rolling-option response contains a negative " + field);
        }
        return value;
    }

    private Long optionalNonnegativeLong(JsonNode array, int index, String field) {
        if (array == null) {
            return null;
        }
        JsonNode node = array.get(index);
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw new HistoricalClientException("Dhan rolling-option response contains an invalid " + field);
        }
        return node.longValue();
    }
}
