package com.marketdata.connectivity.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DhanProtocolTypesTest {

    @Test
    void compositeTokenMatchesRustDecoderLayout() {
        // Same value asserted in rust/dhan-decoder (segment << 32 | security_id).
        DhanInstrumentKey key = new DhanInstrumentKey(DhanExchangeSegment.NSE_EQ, 1333);
        assertEquals(4294968629L, key.compositeToken());
        assertEquals(key, DhanInstrumentKey.fromCompositeToken(key.compositeToken()));
        assertEquals("1333", key.securityIdString());
    }

    @Test
    void sameSecurityIdInDifferentSegmentsYieldsDistinctTokens() {
        long nseFno = new DhanInstrumentKey(DhanExchangeSegment.NSE_FNO, 35000).compositeToken();
        long bseFno = new DhanInstrumentKey(DhanExchangeSegment.BSE_FNO, 35000).compositeToken();
        assertNotEquals(nseFno, bseFno);
        assertEquals(35000L, new DhanInstrumentKey(DhanExchangeSegment.IDX_I, 35000).compositeToken());
    }

    @Test
    void exchangeSegmentCodesMatchAnnexure() {
        assertEquals(0, DhanExchangeSegment.IDX_I.code());
        assertEquals(1, DhanExchangeSegment.NSE_EQ.code());
        assertEquals(2, DhanExchangeSegment.NSE_FNO.code());
        assertEquals(3, DhanExchangeSegment.NSE_CURRENCY.code());
        assertEquals(4, DhanExchangeSegment.BSE_EQ.code());
        assertEquals(5, DhanExchangeSegment.MCX_COMM.code());
        assertEquals(7, DhanExchangeSegment.BSE_CURRENCY.code());
        assertEquals(8, DhanExchangeSegment.BSE_FNO.code());
        assertEquals(DhanExchangeSegment.BSE_FNO, DhanExchangeSegment.fromCode(8).orElseThrow());
        assertTrue(DhanExchangeSegment.fromCode(6).isEmpty());
        assertEquals(DhanExchangeSegment.MCX_COMM, DhanExchangeSegment.fromWireName("MCX_COMM").orElseThrow());
    }

    @Test
    void feedDisconnectReasonIsLittleEndianInt16AtBytes8To9() {
        byte[] payload = {50, 10, 0, 1, 0, 0, 0, 0, 0x27, 0x03}; // 0x0327 = 807
        assertTrue(DhanFeedDisconnect.isFeedDisconnect(payload));
        assertEquals(807, DhanFeedDisconnect.parseReasonCode(payload).orElseThrow());
        assertEquals("Access token is expired", DhanFeedDisconnect.describe(807));
    }

    @Test
    void feedDisconnectParsingRejectsTruncatedAndOtherPackets() {
        assertTrue(DhanFeedDisconnect.parseReasonCode(new byte[]{50, 10, 0, 1, 0, 0, 0, 0, 0x27}).isEmpty());
        assertTrue(DhanFeedDisconnect.parseReasonCode(new byte[]{2, 16, 0, 1, 0, 0, 0, 0, 0x27, 0x03}).isEmpty());
        assertTrue(DhanFeedDisconnect.parseReasonCode(null).isEmpty());
        assertFalse(DhanFeedDisconnect.isFeedDisconnect(new byte[0]));
    }

    @Test
    void retryClassificationOfDocumentedReasons() {
        assertTrue(DhanFeedDisconnect.isNonRetryable(805));
        assertTrue(DhanFeedDisconnect.isNonRetryable(807));
        assertFalse(DhanFeedDisconnect.isNonRetryable(800));
        assertFalse(DhanFeedDisconnect.isNonRetryable(813));
        assertTrue(DhanFeedDisconnect.isAuthenticationFailure(808));
        assertFalse(DhanFeedDisconnect.isAuthenticationFailure(805));
    }

    @Test
    void subscriptionModesMapToDocumentedRequestCodes() {
        assertEquals(15, DhanSubscriptionMode.TICKER.subscribeRequestCode());
        assertEquals(16, DhanSubscriptionMode.TICKER.unsubscribeRequestCode());
        assertEquals(17, DhanSubscriptionMode.QUOTE.subscribeRequestCode());
        assertEquals(18, DhanSubscriptionMode.QUOTE.unsubscribeRequestCode());
        assertEquals(21, DhanSubscriptionMode.FULL.subscribeRequestCode());
        assertEquals(22, DhanSubscriptionMode.FULL.unsubscribeRequestCode());
        assertEquals(DhanSubscriptionMode.FULL, DhanSubscriptionMode.parse(" full "));
    }

    @Test
    void liveFeedValidationPassesWhenDisabledAndForCompleteConfig() {
        ApplicationProperties disabled = com.marketdata.historical.HistoricalTestProperties.create();
        assertTrue(disabled.isDhanLiveFeedConfigurationValid());
        assertTrue(DhanTestProperties.liveEnabled().isDhanLiveFeedConfigurationValid());
    }

    @Test
    void liveFeedValidationRejectsIncompleteConfig() {
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("", "1000000001", 5, 5000, "QUOTE"))
                .isDhanLiveFeedConfigurationValid());
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("tok en", "1000000001", 5, 5000, "QUOTE"))
                .isDhanLiveFeedConfigurationValid());
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("token", " ", 5, 5000, "QUOTE"))
                .isDhanLiveFeedConfigurationValid());
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("token", "1000000001", 6, 5000, "QUOTE"))
                .isDhanLiveFeedConfigurationValid());
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("token", "1000000001", 5, 5001, "QUOTE"))
                .isDhanLiveFeedConfigurationValid());
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("token", "1000000001", 0, 5000, "QUOTE"))
                .isDhanLiveFeedConfigurationValid());
        assertFalse(DhanTestProperties.with(DhanTestProperties.liveDhan("token", "1000000001", 5, 5000, "DEPTH"))
                .isDhanLiveFeedConfigurationValid());
    }
}
