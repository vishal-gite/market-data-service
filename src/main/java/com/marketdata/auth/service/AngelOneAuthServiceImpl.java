package com.marketdata.auth.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link AngelOneAuthService} backed by the documented SmartAPI REST endpoints
 * (https://smartapi.angelbroking.com/docs/User). Endpoint paths, request bodies, headers and
 * response fields follow the official docs and Angel One's official Python SDK
 * ({@code angel-one/smartapi-python}, {@code SmartApi/smartConnect.py}).
 *
 * <p>Credentials, the TOTP and all returned tokens are never logged.</p>
 */
@Service
public class AngelOneAuthServiceImpl implements AngelOneAuthService {

    private static final Logger log = LoggerFactory.getLogger(AngelOneAuthServiceImpl.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    static final String LOGIN_PATH = "/rest/auth/angelbroking/user/v1/loginByPassword";
    static final String GENERATE_TOKENS_PATH = "/rest/auth/angelbroking/jwt/v1/generateTokens";
    static final String DEFAULT_API_BASE_URL = "https://apiconnect.angelone.in";
    /** Official docs: "the session remains active until 12 midnight" - interpreted as IST. */
    static final ZoneId SESSION_ZONE = ZoneId.of("Asia/Kolkata");
    /** Self-imposed back-off after a failed login so reconnect loops cannot hammer the login API. */
    static final Duration LOGIN_FAILURE_COOLDOWN = Duration.ofSeconds(60);
    /** Matches the official SDK's default request timeout (7 s). */
    static final Duration HTTP_TIMEOUT = Duration.ofSeconds(7);

    private final ApplicationProperties.AngelOne config;
    private final AngelOneHttpTransport transport;
    private final Clock clock;
    private final AtomicReference<AngelOneSession> session = new AtomicReference<>();
    private final AtomicReference<String> lastErrorCode = new AtomicReference<>("");
    private volatile Instant loginBlockedUntil = Instant.MIN;
    private volatile boolean credentialsRejected;
    private volatile boolean lastFailureWasRejection;

    @org.springframework.beans.factory.annotation.Autowired
    public AngelOneAuthServiceImpl(ApplicationProperties properties, @Qualifier("wsHttpClient") HttpClient httpClient) {
        this(properties, httpTransport(httpClient), Clock.systemUTC());
    }

    AngelOneAuthServiceImpl(ApplicationProperties properties, AngelOneHttpTransport transport, Clock clock) {
        this.config = properties.provider().angelOne();
        this.transport = transport;
        this.clock = clock;
    }

    static AngelOneHttpTransport httpTransport(HttpClient httpClient) {
        return (uri, headers, body) -> {
            HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                    .timeout(HTTP_TIMEOUT)
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            headers.forEach(builder::header);
            HttpResponse<String> response = httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            return new AngelOneHttpTransport.Response(response.statusCode(), response.body());
        };
    }

    @Override
    public boolean hasConfiguredCredentials() {
        if (!wellFormed(config.apiKey()) || !wellFormed(config.clientCode()) || !wellFormed(config.pin())) {
            return false;
        }
        try {
            TotpGenerator.decodeBase32(config.totpSecret());
            return true;
        } catch (IllegalArgumentException invalidSecret) {
            return false;
        }
    }

    @Override
    public Optional<AngelOneSession> currentSession() {
        AngelOneSession current = session.get();
        return current != null && current.isUsableAt(clock.instant()) ? Optional.of(current) : Optional.empty();
    }

    @Override
    public synchronized Optional<AngelOneSession> getOrCreateSession() {
        Optional<AngelOneSession> current = currentSession();
        if (current.isPresent()) {
            return current;
        }
        if (!hasConfiguredCredentials()) {
            log.error("Angel One credentials (api-key, client-code, pin, totp-secret) are missing or malformed");
            return Optional.empty();
        }
        if (credentialsRejected) {
            log.error("Angel One previously rejected the configured credentials ({}); not retrying login until restart",
                    lastErrorCode.get());
            return Optional.empty();
        }
        if (clock.instant().isBefore(loginBlockedUntil)) {
            log.warn("Angel One login suppressed until {} after a previous failure ({})",
                    loginBlockedUntil, lastErrorCode.get());
            return Optional.empty();
        }
        try {
            return Optional.of(login());
        } catch (AngelOneAuthException e) {
            return Optional.empty();
        }
    }

    @Override
    public synchronized AngelOneSession login() {
        if (!hasConfiguredCredentials()) {
            throw new AngelOneAuthException("Angel One credentials are missing or malformed", "");
        }
        Map<String, String> body = new LinkedHashMap<>();
        body.put("clientcode", config.clientCode().trim());
        body.put("password", config.pin().trim());
        body.put("totp", TotpGenerator.generate(config.totpSecret(), clock.instant()));
        try {
            AngelOneSession issued = call(LOGIN_PATH, baseHeaders(), body, "login");
            session.set(issued);
            loginBlockedUntil = Instant.MIN;
            log.info("Angel One login succeeded for client {}; session valid until {}", maskedClientCode(), issued.expiresAt());
            return issued;
        } catch (AngelOneAuthException e) {
            loginBlockedUntil = clock.instant().plus(LOGIN_FAILURE_COOLDOWN);
            if (lastFailureWasRejection) {
                credentialsRejected = true;
                log.error("Angel One rejected the login ({}). Not retrying automatically, to avoid locking the "
                        + "account: correct api-key/client-code/pin/totp-secret and restart.", e.errorCode());
            }
            throw e;
        }
    }

    @Override
    public synchronized AngelOneSession refresh() {
        AngelOneSession current = session.get();
        if (current == null) {
            throw new AngelOneAuthException("No Angel One session to refresh", "");
        }
        Map<String, String> headers = baseHeaders();
        headers.put("Authorization", "Bearer " + current.jwtToken());
        AngelOneSession refreshed = call(GENERATE_TOKENS_PATH, headers, Map.of("refreshToken", current.refreshToken()), "token refresh");
        session.set(refreshed);
        log.info("Angel One session tokens refreshed; valid until {}", refreshed.expiresAt());
        return refreshed;
    }

    @Override
    public void invalidateSession() {
        if (session.getAndSet(null) != null) {
            log.warn("Angel One session invalidated; the next connection attempt will log in again");
        }
    }

    @Override
    public String apiKey() {
        return config.apiKey() == null ? "" : config.apiKey().trim();
    }

    @Override
    public String clientCode() {
        return config.clientCode() == null ? "" : config.clientCode().trim();
    }

    @Override
    public boolean credentialsRejected() {
        return credentialsRejected;
    }

    @Override
    public Optional<String> lastErrorCode() {
        String code = lastErrorCode.get();
        return code.isEmpty() ? Optional.empty() : Optional.of(code);
    }

    private AngelOneSession call(String path, Map<String, String> headers, Map<String, String> body, String operation) {
        lastFailureWasRejection = false;
        AngelOneHttpTransport.Response response;
        try {
            response = transport.post(endpoint(path), headers, JSON.writeValueAsString(body));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw fail(new AngelOneAuthException("Angel One " + operation + " interrupted", e), "");
        } catch (IOException e) {
            throw fail(new AngelOneAuthException("Angel One " + operation + " request failed: " + e.getMessage(), e), "");
        }
        JsonNode root;
        try {
            root = JSON.readTree(response.body() == null ? "" : response.body());
        } catch (IOException e) {
            throw fail(new AngelOneAuthException("Angel One " + operation + " returned non-JSON (HTTP "
                    + response.statusCode() + ")", e), "");
        }
        String errorCode = root == null ? "" : root.path("errorcode").asText("");
        JsonNode data = root == null ? null : root.path("data");
        if (response.statusCode() != 200 || root == null || !root.path("status").asBoolean(false)
                || data == null || !data.isObject()) {
            String message = root == null ? "" : root.path("message").asText("");
            log.error("Angel One {} rejected: HTTP {}, errorcode '{}', message '{}'",
                    operation, response.statusCode(), errorCode, message);
            // 5xx / 429 are treated as transient; any other well-formed refusal is a rejection.
            lastFailureWasRejection = response.statusCode() < 500 && response.statusCode() != 429;
            throw fail(new AngelOneAuthException("Angel One " + operation + " rejected: " + errorCode + " " + message, errorCode), errorCode);
        }
        String jwt = stripBearer(data.path("jwtToken").asText(""));
        String refreshToken = data.path("refreshToken").asText("");
        String feedToken = data.path("feedToken").asText("");
        if (jwt.isEmpty() || refreshToken.isEmpty() || feedToken.isEmpty()) {
            throw fail(new AngelOneAuthException("Angel One " + operation + " response is missing jwtToken/refreshToken/feedToken", errorCode), errorCode);
        }
        lastErrorCode.set("");
        Instant now = clock.instant();
        return new AngelOneSession(jwt, refreshToken, feedToken, now, nextMidnightIst(now));
    }

    private AngelOneAuthException fail(AngelOneAuthException e, String errorCode) {
        lastErrorCode.set(errorCode == null ? "" : errorCode);
        return e;
    }

    static Instant nextMidnightIst(Instant now) {
        LocalDate today = now.atZone(SESSION_ZONE).toLocalDate();
        return today.plusDays(1).atStartOfDay(SESSION_ZONE).toInstant();
    }

    static String stripBearer(String token) {
        String trimmed = token == null ? "" : token.trim();
        return trimmed.regionMatches(true, 0, "Bearer ", 0, 7) ? trimmed.substring(7).trim() : trimmed;
    }

    /** Official SmartAPI request headers (X-PrivateKey carries the API key). */
    private Map<String, String> baseHeaders() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-Type", "application/json");
        headers.put("Accept", "application/json");
        headers.put("X-UserType", "USER");
        headers.put("X-SourceID", "WEB");
        headers.put("X-ClientLocalIP", orDefault(config.clientLocalIp(), "127.0.0.1"));
        headers.put("X-ClientPublicIP", orDefault(config.clientPublicIp(), "127.0.0.1"));
        headers.put("X-MACAddress", orDefault(config.macAddress(), "00:00:00:00:00:00"));
        headers.put("X-PrivateKey", apiKey());
        return headers;
    }

    private URI endpoint(String path) {
        String base = orDefault(config.apiBaseUrl(), DEFAULT_API_BASE_URL);
        return URI.create(base.endsWith("/") ? base.substring(0, base.length() - 1) + path : base + path);
    }

    private String maskedClientCode() {
        String code = clientCode();
        return code.length() <= 2 ? "**" : code.substring(0, 2) + "*".repeat(code.length() - 2);
    }

    private static String orDefault(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    private static boolean wellFormed(String value) {
        return value != null && !value.isBlank() && value.chars().noneMatch(Character::isWhitespace);
    }
}
