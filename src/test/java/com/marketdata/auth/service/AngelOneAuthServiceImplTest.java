package com.marketdata.auth.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.auth.service.AngelOneAuthService.AngelOneAuthException;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.angelone.AngelOneTestProperties;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AngelOneAuthServiceImplTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    /** 2026-01-15T10:00:00Z = 15:30 IST. */
    private static final Instant NOW = Instant.parse("2026-01-15T10:00:00Z");
    private static final String SUCCESS = """
            {"status":true,"message":"SUCCESS","errorcode":"","data":{"jwtToken":"Bearer jwt-1",
            "refreshToken":"refresh-1","feedToken":"feed-1"}}""";

    private record Call(URI uri, Map<String, String> headers, String body) {
    }

    /** Scripted fake transport: each entry is either a Response or an IOException to throw. */
    private static final class FakeTransport implements AngelOneHttpTransport {
        final Deque<Object> script = new ArrayDeque<>();
        final List<Call> calls = new ArrayList<>();

        FakeTransport respond(int status, String body) {
            script.add(new Response(status, body));
            return this;
        }

        FakeTransport fail(IOException error) {
            script.add(error);
            return this;
        }

        @Override
        public Response post(URI uri, Map<String, String> headers, String jsonBody) throws IOException {
            calls.add(new Call(uri, Map.copyOf(headers), jsonBody));
            Object next = script.poll();
            if (next instanceof IOException e) {
                throw e;
            }
            if (next == null) {
                throw new IOException("no scripted response");
            }
            return (Response) next;
        }
    }

    private static final class MutableClock extends Clock {
        Instant now = NOW;

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    private final FakeTransport transport = new FakeTransport();
    private final MutableClock clock = new MutableClock();

    private AngelOneAuthServiceImpl service(ApplicationProperties properties) {
        return new AngelOneAuthServiceImpl(properties, transport, clock);
    }

    private AngelOneAuthServiceImpl service() {
        return service(AngelOneTestProperties.liveEnabled());
    }

    @Test
    void totpMatchesRfc6238Sha1VectorsTruncatedToSixDigits() {
        String secret = AngelOneTestProperties.TEST_TOTP_SECRET;
        assertEquals("287082", TotpGenerator.generate(secret, Instant.ofEpochSecond(59)));
        assertEquals("081804", TotpGenerator.generate(secret, Instant.ofEpochSecond(1111111109)));
        assertEquals("050471", TotpGenerator.generate(secret, Instant.ofEpochSecond(1111111111)));
        assertEquals("287082", TotpGenerator.generate("gezd gnbv-gy3t qojq gezd gnbv gy3t qojq==", Instant.ofEpochSecond(59)));
        assertThrows(IllegalArgumentException.class, () -> TotpGenerator.decodeBase32("not base32!"));
    }

    @Test
    void loginPostsDocumentedBodyAndHeadersAndBuildsSession() throws Exception {
        transport.respond(200, SUCCESS);
        AngelOneAuthServiceImpl service = service();

        AngelOneSession session = service.login();

        assertEquals("jwt-1", session.jwtToken());
        assertEquals("refresh-1", session.refreshToken());
        assertEquals("feed-1", session.feedToken());
        assertEquals(NOW, session.obtainedAt());
        assertEquals(Instant.parse("2026-01-15T18:30:00Z"), session.expiresAt());

        Call call = transport.calls.getFirst();
        assertEquals(URI.create("https://apiconnect.example.test" + AngelOneAuthServiceImpl.LOGIN_PATH), call.uri());
        assertEquals("test-api-key", call.headers().get("X-PrivateKey"));
        assertEquals("USER", call.headers().get("X-UserType"));
        assertEquals("WEB", call.headers().get("X-SourceID"));
        assertEquals("10.0.0.1", call.headers().get("X-ClientLocalIP"));
        assertEquals("203.0.113.5", call.headers().get("X-ClientPublicIP"));
        assertEquals("AA:BB:CC:DD:EE:FF", call.headers().get("X-MACAddress"));
        assertEquals("application/json", call.headers().get("Content-Type"));
        assertFalse(call.headers().containsKey("Authorization"));
        JsonNode body = JSON.readTree(call.body());
        assertEquals("T12345", body.get("clientcode").asText());
        assertEquals("1111", body.get("password").asText());
        assertEquals(TotpGenerator.generate(AngelOneTestProperties.TEST_TOTP_SECRET, NOW), body.get("totp").asText());
        assertEquals(3, body.size());
    }

    @Test
    void getOrCreateSessionCachesUntilMidnightIstThenLogsInAgain() {
        transport.respond(200, SUCCESS).respond(200, SUCCESS.replace("jwt-1", "jwt-2"));
        AngelOneAuthServiceImpl service = service();

        assertEquals("jwt-1", service.getOrCreateSession().orElseThrow().jwtToken());
        assertEquals("jwt-1", service.getOrCreateSession().orElseThrow().jwtToken());
        assertEquals(1, transport.calls.size());

        clock.now = Instant.parse("2026-01-15T18:30:00Z");
        assertTrue(service.currentSession().isEmpty());
        assertEquals("jwt-2", service.getOrCreateSession().orElseThrow().jwtToken());
        assertEquals(2, transport.calls.size());
    }

    @Test
    void rejectedLoginMarksCredentialsRejectedAndStopsRetrying() {
        transport.respond(200, """
                {"status":false,"message":"Invalid totp","errorcode":"AB1050","data":null}""");
        AngelOneAuthServiceImpl service = service();

        assertTrue(service.getOrCreateSession().isEmpty());
        assertTrue(service.credentialsRejected());
        assertEquals("AB1050", service.lastErrorCode().orElseThrow());

        clock.now = NOW.plusSeconds(3600);
        assertTrue(service.getOrCreateSession().isEmpty());
        assertEquals(1, transport.calls.size());
    }

    @Test
    void transientFailuresApplyCooldownWithoutRejectingCredentials() {
        transport.fail(new IOException("connection reset"))
                .respond(503, "{\"status\":false,\"message\":\"busy\",\"errorcode\":\"AB2000\"}")
                .respond(200, SUCCESS);
        AngelOneAuthServiceImpl service = service();

        assertTrue(service.getOrCreateSession().isEmpty());
        assertFalse(service.credentialsRejected());
        assertTrue(service.getOrCreateSession().isEmpty());
        assertEquals(1, transport.calls.size(), "cooldown suppresses the immediate retry");

        clock.now = NOW.plus(AngelOneAuthServiceImpl.LOGIN_FAILURE_COOLDOWN);
        assertTrue(service.getOrCreateSession().isEmpty());
        assertFalse(service.credentialsRejected(), "5xx is transient");

        clock.now = clock.now.plus(AngelOneAuthServiceImpl.LOGIN_FAILURE_COOLDOWN);
        assertTrue(service.getOrCreateSession().isPresent());
        assertEquals(3, transport.calls.size());
    }

    @Test
    void nonJsonResponseIsTransient() {
        transport.respond(200, "<html>gateway</html>");
        AngelOneAuthServiceImpl service = service();

        assertThrows(AngelOneAuthException.class, service::login);
        assertFalse(service.credentialsRejected());
    }

    @Test
    void responseMissingTokensFails() {
        transport.respond(200, "{\"status\":true,\"message\":\"SUCCESS\",\"errorcode\":\"\",\"data\":{\"jwtToken\":\"j\"}}");
        assertThrows(AngelOneAuthException.class, service()::login);
    }

    @Test
    void refreshUsesGenerateTokensWithBearerJwtAndRefreshToken() throws Exception {
        transport.respond(200, SUCCESS).respond(200, SUCCESS.replace("jwt-1", "jwt-2").replace("feed-1", "feed-2"));
        AngelOneAuthServiceImpl service = service();
        service.login();

        AngelOneSession refreshed = service.refresh();

        assertEquals("jwt-2", refreshed.jwtToken());
        assertEquals("feed-2", service.currentSession().orElseThrow().feedToken());
        Call call = transport.calls.get(1);
        assertEquals(URI.create("https://apiconnect.example.test" + AngelOneAuthServiceImpl.GENERATE_TOKENS_PATH), call.uri());
        assertEquals("Bearer jwt-1", call.headers().get("Authorization"));
        assertEquals("refresh-1", JSON.readTree(call.body()).get("refreshToken").asText());
    }

    @Test
    void refreshWithoutSessionFails() {
        assertThrows(AngelOneAuthException.class, service()::refresh);
        assertTrue(transport.calls.isEmpty());
    }

    @Test
    void invalidateSessionForcesNextLogin() {
        transport.respond(200, SUCCESS).respond(200, SUCCESS);
        AngelOneAuthServiceImpl service = service();
        service.getOrCreateSession();

        service.invalidateSession();

        assertTrue(service.currentSession().isEmpty());
        assertTrue(service.getOrCreateSession().isPresent());
        assertEquals(2, transport.calls.size());
    }

    @Test
    void missingCredentialsNeverCallTheApi() {
        AngelOneAuthServiceImpl service = service(AngelOneTestProperties.with(ApplicationProperties.AngelOne.disabled()));

        assertFalse(service.hasConfiguredCredentials());
        assertTrue(service.getOrCreateSession().isEmpty());
        assertThrows(AngelOneAuthException.class, service::login);
        assertTrue(transport.calls.isEmpty());
        assertFalse(service.credentialsRejected());
    }

    @Test
    void helpersStripBearerAndComputeNextIstMidnight() {
        assertEquals("abc", AngelOneAuthServiceImpl.stripBearer("Bearer abc"));
        assertEquals("abc", AngelOneAuthServiceImpl.stripBearer("bearer  abc "));
        assertEquals("abc", AngelOneAuthServiceImpl.stripBearer("abc"));
        assertEquals("", AngelOneAuthServiceImpl.stripBearer(null));
        // 19:00Z = 00:30 IST next day -> midnight after that
        assertEquals(Instant.parse("2026-01-16T18:30:00Z"),
                AngelOneAuthServiceImpl.nextMidnightIst(Instant.parse("2026-01-15T19:00:00Z")));
    }

    @Test
    void sessionToStringRedactsTokens() {
        AngelOneSession session = new AngelOneSession("jwt-secret", "refresh-secret", "feed-secret", NOW, NOW);
        assertFalse(session.toString().contains("secret"));
    }
}
