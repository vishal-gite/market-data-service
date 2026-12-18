package com.marketdata.connectivity.session;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("marketdata.broker-session")
public record BrokerSessionProperties(URI baseUrl, String consumer, String bearerToken, String owner,
                                      String account, String application, boolean allowInsecureMock,
                                      Duration requestTimeout, Duration pollInterval, Duration maxValidationAge,
                                      Duration maxOutage, Duration expiryMargin, Duration socketCloseTimeout) {

    public BrokerSessionProperties {
        require(between(requestTimeout, Duration.ofMillis(100), Duration.ofSeconds(30))
                        && between(pollInterval, Duration.ofMillis(100), Duration.ofMinutes(1))
                        && between(maxValidationAge, pollInterval, Duration.ofMinutes(15))
                        && between(maxOutage, pollInterval, Duration.ofMinutes(15))
                        && between(expiryMargin, Duration.ZERO, Duration.ofMinutes(5))
                        && between(socketCloseTimeout, Duration.ofMillis(100), Duration.ofSeconds(30)),
                "Invalid BSS consumer timing policy");
        if (baseUrl != null) {
            require(base(baseUrl) && ("https".equals(baseUrl.getScheme())
                            || allowInsecureMock && "http".equals(baseUrl.getScheme())
                                && ("bss".equals(baseUrl.getHost()) || "127.0.0.1".equals(baseUrl.getHost()))),
                    "BSS requires HTTPS outside the disposable fixture");
            require(identifier(consumer) && identifier(owner) && identifier(account) && identifier(application)
                            && bearerToken != null && bearerToken.matches("[A-Za-z0-9_-]{32,200}"),
                    "Invalid BSS consumer or expected owner/account/application binding");
        }
    }

    public URI kiteEndpoint(String configured, boolean websocket) {
        URI endpoint;
        try {
            endpoint = URI.create(configured);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid Kite market-data endpoint");
        }
        URI production = URI.create(websocket ? "wss://ws.kite.trade" : "https://api.kite.trade");
        if (production.equals(endpoint) && !allowInsecureMock) {
            return endpoint;
        }
        if (allowInsecureMock && base(endpoint) && (websocket ? "ws" : "http").equals(endpoint.getScheme())
                && ("mock".equals(endpoint.getHost()) || "127.0.0.1".equals(endpoint.getHost()))) {
            return endpoint;
        }
        throw new IllegalArgumentException("Kite market-data endpoint does not match the configured environment");
    }

    private static boolean base(URI uri) {
        return uri.getHost() != null && uri.getUserInfo() == null && uri.getRawQuery() == null
                && uri.getRawFragment() == null && uri.getRawPath().isEmpty()
                && (uri.getPort() == -1 || uri.getPort() > 0 && uri.getPort() <= 65535);
    }

    private static boolean identifier(String value) {
        return value != null && value.matches("[A-Za-z0-9_-]{1,100}");
    }

    private static boolean between(Duration value, Duration min, Duration max) {
        return value != null && value.compareTo(min) >= 0 && value.compareTo(max) <= 0;
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalArgumentException(message);
        }
    }

    @Override
    public String toString() {
        return "BrokerSessionProperties[redacted]";
    }
}
