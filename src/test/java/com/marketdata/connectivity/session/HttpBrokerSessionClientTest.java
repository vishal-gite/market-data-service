package com.marketdata.connectivity.session;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpBrokerSessionClientTest {
    private final MutableClock clock = new MutableClock();
    private final AtomicInteger credentialReads = new AtomicInteger();
    private HttpServer server;
    private HttpBrokerSessionClient client;
    private volatile int statusCode = 200;
    private volatile String account = "FIX123";
    private volatile String apiKey = "fixture-app-key";
    private volatile String state = "ACTIVE";
    private volatile long revision = 2;
    private volatile long generation = 1;
    private volatile Instant validation = clock.instant();
    private volatile Instant expiry = clock.instant().plusSeconds(50);

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/kite", exchange -> {
            try (exchange) {
                byte[] body = new byte[0];
                int code = statusCode;
                var uri = exchange.getRequestURI();
                if (uri.getPath().endsWith("/recheck")) {
                    code = 204;
                } else if (code == 200) {
                    String status = version();
                    if (uri.getPath().endsWith("/credentials")) {
                        credentialReads.incrementAndGet();
                        status = "{\"status\":" + status + ",\"apiKey\":\"" + apiKey + "\",\"accessToken\":\"fixture-token\"}";
                    }
                    body = status.getBytes(StandardCharsets.UTF_8);
                }
                exchange.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        var settings = new BrokerSessionProperties(URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                "mbdc", "fixture_mbdc_token_000000000000000", "fixture", "FIX123", "fixture-app", true,
                Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofSeconds(6),
                Duration.ZERO, Duration.ofSeconds(1));
        client = new HttpBrokerSessionClient(settings, "fixture-app-key", JsonMapper.builder().findAndAddModules().build(),
                clock, HttpClient.newHttpClient());
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void startupUsesLatestGenerationAndReconcilesAfterMissingAndStaleResponses() {
        assertTrue(client.current().isEmpty());
        client.poll();
        assertEquals(1, client.current().orElseThrow().generation());
        assertEquals(expiry, client.status().expiresAt());

        generation = 3;
        revision = 8;
        client.poll();
        assertEquals(3, client.current().orElseThrow().generation());

        generation = 2;
        revision = 7;
        client.poll();
        client.reportTokenRejection(2);
        assertEquals(3, client.current().orElseThrow().generation());
        assertEquals(2, credentialReads.get());
    }

    @Test
    void outageIsBoundedByContactAgeValidationAgeAndHardExpiry() {
        client.poll();
        statusCode = 503;
        client.poll();
        assertEquals("BSS_UNAVAILABLE_CACHED", client.status().state());
        clock.advance(6);
        assertTrue(client.current().isEmpty());

        statusCode = 200;
        revision++;
        validation = clock.instant();
        expiry = clock.instant().plusSeconds(2);
        client.poll();
        assertTrue(client.current().isPresent());
        clock.advance(2);
        assertTrue(client.current().isEmpty());
        assertEquals("EXPIRED", client.status().state());

        expiry = clock.instant().plusSeconds(50);
        revision++;
        clock.advance(8);
        client.poll();
        assertTrue(client.current().isEmpty());
    }

    @Test
    void knownInvalidationAndUnauthorizedResponsesWithdrawTheCache() {
        client.poll();
        state = "INVALID";
        revision++;
        client.poll();
        assertTrue(client.current().isEmpty());
        statusCode = 503;
        client.poll();
        assertTrue(client.current().isEmpty());

        state = "ACTIVE";
        revision++;
        statusCode = 200;
        client.poll();
        assertTrue(client.current().isPresent());
        statusCode = 403;
        client.poll();
        assertTrue(client.current().isEmpty());
        assertEquals("BSS_ACCESS_DENIED", client.status().state());
    }

    @Test
    void mismatchedAccountAndApiApplicationKeyNeverLoadUsableCredentials() {
        account = "OTHER123";
        client.poll();
        assertEquals(0, credentialReads.get());
        assertEquals("BINDING_MISMATCH", client.status().state());
        account = "FIX123";
        apiKey = "different-api-key";
        client.poll();
        assertEquals(1, credentialReads.get());
        assertTrue(client.current().isEmpty());
        assertEquals("BINDING_MISMATCH", client.status().state());
    }

    private String version() {
        return """
                {"consumerId":"mbdc","socketSlots":1,"session":{
                  "scope":{"owner":"fixture","provider":"KITE","account":"%s","application":"fixture-app"},
                  "revision":%d,"generation":%d,"sessionId":"%s","state":"%s",
                  "expiresAt":"%s","validatedAt":"%s","usableUntil":"%s","usable":%b}}
                """.formatted(account, revision, generation, new UUID(0, generation), state, expiry, validation, expiry,
                "ACTIVE".equals(state));
    }

    private static final class MutableClock extends Clock {
        private Instant now = Instant.parse("2026-12-18T03:45:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
        @Override public Instant instant() { return now; }
        void advance(int seconds) { now = now.plusSeconds(seconds); }
    }
}
