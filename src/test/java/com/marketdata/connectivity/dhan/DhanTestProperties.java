package com.marketdata.connectivity.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.historical.HistoricalTestProperties;

/** Builds {@link ApplicationProperties} with a custom {@link ApplicationProperties.Dhan} record. */
public final class DhanTestProperties {

    private DhanTestProperties() {
    }

    public static ApplicationProperties.Dhan liveDhan(String token, String clientId, int connections,
                                                      int tokensPerConnection, String mode) {
        return new ApplicationProperties.Dhan(false, token, "", "", "", "", 0,
                true, clientId, "wss://api-feed.dhan.co", connections, tokensPerConnection, mode,
                "https://images.dhan.co/api-data/api-scrip-master.csv", false);
    }

    public static ApplicationProperties liveEnabled() {
        return with(liveDhan("token-abc", "1000000001", 5, 5000, "QUOTE"));
    }

    public static ApplicationProperties with(ApplicationProperties.Dhan dhan) {
        ApplicationProperties base = HistoricalTestProperties.create();
        return new ApplicationProperties(
                new ApplicationProperties.Provider(base.provider().historicalSelection(), base.provider().kite(), dhan),
                base.ingestion(), base.buffer(), base.health(), base.historical());
    }
}
