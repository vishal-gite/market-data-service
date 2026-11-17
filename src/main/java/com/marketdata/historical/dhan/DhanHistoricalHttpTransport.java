package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;

public interface DhanHistoricalHttpTransport {
    JsonNode post(String endpoint, String accessToken, Object requestBody);
}
