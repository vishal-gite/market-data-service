package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionObservation;
import com.marketdata.historical.dhan.rollingoption.RollingOptionSeriesRequest;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Client for Dhan's ATM-relative rolling-option historical series endpoint
 * ({@code /v2/charts/rollingoption} per this mandate's own field specification).
 *
 * <p><strong>Verification status:</strong> the exact request/response field names implemented
 * here could not be confirmed against Dhan's live, credential-gated API documentation in this
 * environment (the public docs site renders its content client-side and could not be retrieved
 * as plain text). This client is implemented strictly from the field-level description supplied
 * by the governing mandate, follows the same parallel-array response convention Dhan uses for
 * its other historical endpoints ({@link com.marketdata.historical.dhan.DhanHistoricalClient}),
 * and is disabled by default via {@code marketdata.provider.dhan.rolling-option-enabled}. Do not
 * enable in any environment until the request/response shape has been confirmed against a real
 * Dhan sandbox response, per the mandate's own instruction to flag unverifiable integrations
 * rather than silently asserting correctness.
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
    private static final DateTimeFormatter DATE_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final ApplicationProperties properties;
    private final DhanHistoricalHttpTransport transport;
    private final DhanRequestRateLimiter requestLimiter;
    private final MeterRegistry meters;
    private final ZoneId requestZone;
    private final ApplicationProperties.TimestampUnit timestampUnit;
    private final Instant timestampEpoch;

    public DhanRollingOptionClient(
            ApplicationProperties properties,
            DhanHistoricalHttpTransport transport,
            MeterRegistry meters
    ) {
        this.properties = properties;
        this.transport = transport;
        this.meters = meters;
        this.requestLimiter = new DhanRequestRateLimiter(properties);
        this.requestZone = ZoneId.of(properties.provider().dhan().requestTimezone());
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
        LocalDateTime fromLocal = LocalDateTime.ofInstant(request.from(), requestZone);
        LocalDateTime toLocal = LocalDateTime.ofInstant(request.to(), requestZone);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("underlyingSecurityId", request.underlyingSecurityId());
        body.put("exchangeSegment", request.exchangeSegment());
        body.put("expirySeries", request.expirySeries().name());
        body.put("atmOffset", request.atmOffset());
        body.put("optionType", request.optionType().name());
        body.put("fromDate", fromLocal.format(DATE_TIME_FORMAT));
        body.put("toDate", toLocal.format(DATE_TIME_FORMAT));
        body.put("interval", request.intervalCode());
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
        JsonNode opens = requiredArray(response, "open");
        JsonNode highs = requiredArray(response, "high");
        JsonNode lows = requiredArray(response, "low");
        JsonNode closes = requiredArray(response, "close");
        JsonNode volumes = requiredArray(response, "volume");
        JsonNode oi = requiredArray(response, "open_interest");
        JsonNode strikes = requiredArray(response, "strike");
        JsonNode expiries = requiredArray(response, "expiry");
        JsonNode spots = requiredArray(response, "underlying_price");
        JsonNode ivs = response.get("implied_volatility");
        int size = timestamps.size();
        if (opens.size() != size || highs.size() != size || lows.size() != size
                || closes.size() != size || volumes.size() != size || oi.size() != size
                || strikes.size() != size || expiries.size() != size || spots.size() != size
                || (ivs != null && !ivs.isNull() && (!ivs.isArray() || ivs.size() != size))) {
            throw new HistoricalClientException("Dhan rolling-option response arrays have inconsistent lengths");
        }
        List<RollingOptionObservation> observations = new ArrayList<>(size);
        Instant previous = null;
        for (int i = 0; i < size; i++) {
            Instant observationTime = parseTimestamp(timestamps.get(i));
            if (previous != null && !observationTime.isAfter(previous)) {
                throw new HistoricalClientException(
                        "Dhan rolling-option response timestamps are duplicated or out of order");
            }
            previous = observationTime;
            BigDecimal impliedVolatility = ivs == null || ivs.isNull() || ivs.get(i).isNull()
                    ? null : price(ivs.get(i), "implied_volatility");
            observations.add(new RollingOptionObservation(
                    request.underlyingSecurityId(),
                    request.exchangeSegment(),
                    request.expirySeries(),
                    request.atmOffset(),
                    request.optionType(),
                    observationTime,
                    price(opens.get(i), "open"),
                    price(highs.get(i), "high"),
                    price(lows.get(i), "low"),
                    price(closes.get(i), "close"),
                    nonnegativeLong(volumes.get(i), "volume"),
                    nonnegativeLong(oi.get(i), "open_interest"),
                    price(strikes.get(i), "strike"),
                    parseExpiry(expiries.get(i)),
                    price(spots.get(i), "underlying_price"),
                    impliedVolatility,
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

    private LocalDate parseExpiry(JsonNode node) {
        if (node == null || node.isNull() || !node.isTextual()) {
            throw new HistoricalClientException("Dhan rolling-option response contains an invalid expiry");
        }
        try {
            return LocalDate.parse(node.textValue());
        } catch (RuntimeException invalidDate) {
            throw new HistoricalClientException("Dhan rolling-option response contains an unparsable expiry", invalidDate);
        }
    }

    private BigDecimal price(JsonNode node, String field) {
        if (node == null || !node.isNumber()) {
            throw new HistoricalClientException("Dhan rolling-option response contains a non-numeric " + field);
        }
        BigDecimal value = node.decimalValue();
        if (value.signum() < 0) {
            throw new HistoricalClientException("Dhan rolling-option response contains a negative " + field);
        }
        return value;
    }

    private long nonnegativeLong(JsonNode node, String field) {
        if (node == null || !node.isIntegralNumber() || !node.canConvertToLong() || node.longValue() < 0) {
            throw new HistoricalClientException("Dhan rolling-option response contains an invalid " + field);
        }
        return node.longValue();
    }
}
