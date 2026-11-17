package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.client.RestClientException;
import com.marketdata.historical.client.HistoricalClientException;

@Component
@ConditionalOnProperty(name = "marketdata.provider.historical-selection", havingValue = "dhan")
public class RestClientDhanHistoricalHttpTransport implements DhanHistoricalHttpTransport {
    private static final String BASE_URL = "https://api.dhan.co";
    private final RestClient restClient;

    @Autowired
    public RestClientDhanHistoricalHttpTransport(RestClient.Builder builder) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(3_000);
        requestFactory.setReadTimeout(10_000);
        this.restClient = builder.baseUrl(BASE_URL).requestFactory(requestFactory).build();
    }

    RestClientDhanHistoricalHttpTransport(RestClient restClient) {
        this.restClient = restClient;
    }

    @Override
    public JsonNode post(String endpoint, String accessToken, Object requestBody) {
        try {
            return restClient.post()
                    .uri(endpoint)
                    .header("access-token", accessToken)
                    .header("Content-Type", "application/json")
                    .body(requestBody)
                    .retrieve()
                    .body(JsonNode.class);
        } catch (RestClientResponseException responseError) {
            int status = responseError.getStatusCode().value();
            throw new DhanHttpException(status, status == 429 || status >= 500);
        } catch (ResourceAccessException networkError) {
            throw new DhanHttpException(true);
        } catch (RestClientException invalidResponse) {
            throw new HistoricalClientException("Dhan historical response could not be decoded");
        }
    }
}
