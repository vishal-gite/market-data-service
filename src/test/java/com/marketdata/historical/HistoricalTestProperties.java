package com.marketdata.historical;

import com.marketdata.config.application.ApplicationProperties;

import java.time.Duration;
import java.util.List;

public final class HistoricalTestProperties {

    private HistoricalTestProperties() {}

    public static ApplicationProperties create() {
        return new ApplicationProperties(
                new ApplicationProperties.Provider("kite", new ApplicationProperties.Kite(
                        "key", "secret", "http://localhost/callback", "encryption",
                        Duration.ofMinutes(30), 1, 1000, true, 3
                ), new ApplicationProperties.Dhan(false, "", "", "", "", "", 0,
                        false, "", "", 0, 0, "", "", false)),
                new ApplicationProperties.Ingestion(1, 1024, Duration.ofSeconds(5), Duration.ofSeconds(2), 256, Duration.ofMillis(50)),
                new ApplicationProperties.Buffer(500, Duration.ofSeconds(1)),
                new ApplicationProperties.Health(
                        Duration.ofSeconds(15), Duration.ofMillis(500), Duration.ofSeconds(10), 0
                ),
                new ApplicationProperties.Historical(
                        true,
                        "minute",
                        new ApplicationProperties.Underlying(true),
                        new ApplicationProperties.Options(true, List.of("NIFTY", "BANKNIFTY")),
                        new ApplicationProperties.Futures(true),
                        new ApplicationProperties.Backfill(50, 2, 3, 2)
                )
        );
    }
}
