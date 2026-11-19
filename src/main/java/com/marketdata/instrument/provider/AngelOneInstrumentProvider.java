package com.marketdata.instrument.provider;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Downloads Angel One's public instrument master JSON, modelled on {@link DhanInstrumentProvider}.
 * Default source:
 * {@code https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json}
 * (public, no auth; ~40 MB JSON array).
 *
 * <p>Deliberately NOT a Spring bean, for the same reason as {@link DhanInstrumentProvider}:
 * {@code InstrumentMasterServiceImpl} injects {@link InstrumentProvider} by type and expects
 * the Kite format. It is owned by {@code AngelOneInstrumentMappingSyncService}.</p>
 */
public class AngelOneInstrumentProvider implements InstrumentProvider {

    private static final Logger log = LoggerFactory.getLogger(AngelOneInstrumentProvider.class);
    public static final String DEFAULT_INSTRUMENTS_URL =
            "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json";

    private final String instrumentsUrl;
    private final HttpClient httpClient;

    public AngelOneInstrumentProvider(String instrumentsUrl, HttpClient httpClient) {
        this.instrumentsUrl = instrumentsUrl == null || instrumentsUrl.isBlank()
                ? DEFAULT_INSTRUMENTS_URL : instrumentsUrl.trim();
        this.httpClient = httpClient;
    }

    @Override
    public InputStream downloadInstrumentsStream() {
        log.info("Initiating Angel One instrument master stream download from: {}", instrumentsUrl);
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(instrumentsUrl))
                    .timeout(Duration.ofSeconds(120))
                    .GET()
                    .build();
            HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() != 200) {
                response.body().close();
                throw new MasterDownloadFailedException(
                        "Angel One returned non-200 HTTP response: " + response.statusCode());
            }
            return response.body();
        } catch (MasterDownloadFailedException e) {
            throw e;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.error("Failed to connect to Angel One instrument master endpoint", e);
            throw new MasterDownloadFailedException(
                    "Failed connecting to Angel One instrument master URL: " + e.getMessage(), e);
        }
    }

    @Override
    public String getSourceUrl() {
        return instrumentsUrl;
    }
}
