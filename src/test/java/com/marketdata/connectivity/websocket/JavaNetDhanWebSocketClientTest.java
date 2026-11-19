package com.marketdata.connectivity.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JavaNetDhanWebSocketClientTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void connectUriFollowsDocumentedQueryAndEncodesCredentials() {
        URI uri = JavaNetDhanWebSocketClient.buildConnectUri("wss://api-feed.dhan.co", "ab+c/=", "1000000001");

        assertEquals("wss://api-feed.dhan.co?version=2&token=ab%2Bc%2F%3D&clientId=1000000001&authType=2",
                uri.toString());
    }

    @Test
    void subscribeMessageMatchesDocumentedJsonShape() throws Exception {
        List<String> messages = JavaNetDhanWebSocketClient.buildInstrumentMessages(15, List.of(
                new DhanInstrumentKey(DhanExchangeSegment.NSE_EQ, 1333),
                new DhanInstrumentKey(DhanExchangeSegment.BSE_EQ, 532540)));

        assertEquals(1, messages.size());
        assertEquals(mapper.readTree("""
                {"RequestCode":15,"InstrumentCount":2,"InstrumentList":[
                  {"ExchangeSegment":"NSE_EQ","SecurityId":"1333"},
                  {"ExchangeSegment":"BSE_EQ","SecurityId":"532540"}]}
                """), mapper.readTree(messages.getFirst()));
    }

    @Test
    void largeSubscriptionsAreSplitIntoMessagesOfAtMost100Instruments() throws Exception {
        List<DhanInstrumentKey> keys = IntStream.range(0, 250)
                .mapToObj(i -> new DhanInstrumentKey(DhanExchangeSegment.NSE_FNO, 40000 + i))
                .toList();

        List<String> messages = JavaNetDhanWebSocketClient.buildInstrumentMessages(21, keys);

        assertEquals(3, messages.size());
        int[] expectedCounts = {100, 100, 50};
        for (int i = 0; i < messages.size(); i++) {
            JsonNode node = mapper.readTree(messages.get(i));
            assertEquals(21, node.get("RequestCode").asInt());
            assertEquals(expectedCounts[i], node.get("InstrumentCount").asInt());
            assertEquals(expectedCounts[i], node.get("InstrumentList").size());
        }
        assertEquals("40200", mapper.readTree(messages.get(2)).get("InstrumentList").get(0).get("SecurityId").asText());
    }

    @Test
    void disconnectMessageIsRequestCode12() throws Exception {
        assertEquals(mapper.readTree("{\"RequestCode\":12}"),
                mapper.readTree(JavaNetDhanWebSocketClient.buildDisconnectMessage()));
    }
}
