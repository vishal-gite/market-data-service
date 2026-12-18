package com.marketdata.historical.client;

import com.marketdata.connectivity.session.BrokerSessionClient.Credentials;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.TokenException;
import com.zerodhatech.models.HistoricalData;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.Date;
import org.json.JSONException;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriComponentsBuilder;

@Component
public final class DefaultHistoricalApiClientFactory implements HistoricalApiClientFactory {
    private final HttpClient client;
    private final URI baseUrl;
    private final Duration timeout;

    public DefaultHistoricalApiClientFactory(BrokerSessionProperties settings,
            @Value("${marketdata.provider.kite.historical-base-url:https://api.kite.trade}") String baseUrl,
            @Value("${marketdata.provider.kite.historical-request-timeout:PT10S}") Duration timeout) {
        this.baseUrl = settings.kiteEndpoint(baseUrl, false);
        if (timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofMinutes(1)) > 0) {
            throw new IllegalArgumentException("Invalid Kite historical timeout");
        }
        this.timeout = timeout;
        client = HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER).build();
    }

    @Override
    public HistoricalData getHistoricalData(Credentials credentials, Date from, Date to, String instrumentToken,
                                            String interval, boolean continuous, boolean fetchOpenInterest)
            throws KiteException, IOException {
        var format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        var uri = UriComponentsBuilder.fromUri(baseUrl).pathSegment("instruments", "historical", instrumentToken, interval)
                .queryParam("from", format.format(from)).queryParam("to", format.format(to))
                .queryParam("continuous", continuous ? 1 : 0).queryParam("oi", fetchOpenInterest ? 1 : 0)
                .build().encode().toUri();
        var request = HttpRequest.newBuilder(uri).GET().timeout(timeout)
                .header("X-Kite-Version", "3")
                .header("Authorization", "token " + credentials.apiKey() + ":" + credentials.accessToken()).build();
        HttpResponse<String> response;
        try {
            response = client.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Kite historical request interrupted");
        }
        int code = response.statusCode();
        if (code < 200 || code >= 300) {
            if (code == 403 && isTokenRejection(response.body())) {
                throw new TokenException("Kite rejected the session credential", code);
            }
            throw new KiteException("Kite historical request failed", code);
        }
        try {
            var historicalData = new HistoricalData();
            historicalData.parseResponse(new JSONObject(response.body()));
            return historicalData;
        } catch (JSONException malformed) {
            throw new HistoricalClientException("Malformed Kite historical response");
        }
    }

    private boolean isTokenRejection(String body) {
        try {
            return "TokenException".equals(new JSONObject(body).optString("error_type"));
        } catch (JSONException malformed) {
            return false;
        }
    }
}
