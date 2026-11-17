package com.marketdata.instrument.provider;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@Component
public class KiteInstrumentProvider implements InstrumentProvider {

    private static final Logger log = LoggerFactory.getLogger(KiteInstrumentProvider.class);

    private final String kiteInstrumentsUrl;
    private final HttpClient httpClient;

    public KiteInstrumentProvider(
            @Value("${marketdata.provider.kite.instruments-url:https://api.kite.trade/instruments}") String url,
            HttpClient wsHttpClient
    ) {
        this.kiteInstrumentsUrl = url;
        this.httpClient = wsHttpClient;
    }

    @Override
    public InputStream downloadInstrumentsStream() {
        log.info("Initiating instruments master stream download from: {}", kiteInstrumentsUrl);
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteInstrumentsUrl))
                    .timeout(Duration.ofSeconds(60))
                    .GET()
                    .build();

            HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());

            if (response.statusCode() != 200) {
                throw new MasterDownloadFailedException("Kite returned non-200 HTTP response: " + response.statusCode());
            }

            return response.body();
        } catch (Exception e) {
            log.error("Failed to connect to Kite instruments master endpoint", e);
            throw new MasterDownloadFailedException("Failed connecting to broker master URL: " + e.getMessage(), e);
        }
    }

    @Override
    public String getSourceUrl() {
        return kiteInstrumentsUrl;
    }
}