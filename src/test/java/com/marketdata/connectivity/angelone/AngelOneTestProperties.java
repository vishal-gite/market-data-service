package com.marketdata.connectivity.angelone;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;

/** Builds {@link ApplicationProperties} with a custom {@link ApplicationProperties.AngelOne} record. Placeholder credentials only. */
public final class AngelOneTestProperties {

    /** RFC 6238 test secret ("12345678901234567890" in base32) - not a real credential. */
    public static final String TEST_TOTP_SECRET = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";

    private AngelOneTestProperties() {
    }

    public static ApplicationProperties.AngelOne liveAngelOne(int connections, int tokensPerConnection, String mode) {
        return new ApplicationProperties.AngelOne(true, "test-api-key", "T12345", "1111", TEST_TOTP_SECRET,
                "https://apiconnect.example.test", "wss://smartapisocket.example.test/smart-stream",
                connections, tokensPerConnection, mode,
                "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
                "10.0.0.1", "203.0.113.5", "AA:BB:CC:DD:EE:FF");
    }

    public static ApplicationProperties liveEnabled() {
        return with(liveAngelOne(1, 1000, "QUOTE"));
    }

    public static ApplicationProperties with(ApplicationProperties.AngelOne angelOne) {
        ApplicationProperties base = HistoricalTestProperties.create();
        return new ApplicationProperties(
                new ApplicationProperties.Provider(base.provider().historicalSelection(), base.provider().kite(),
                        base.provider().dhan(), angelOne),
                base.ingestion(), base.buffer(), base.health(), base.historical());
    }
}
