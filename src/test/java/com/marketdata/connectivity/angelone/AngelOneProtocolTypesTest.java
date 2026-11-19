package com.marketdata.connectivity.angelone;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.config.application.ApplicationProperties.AngelOne;
import com.marketdata.config.application.ApplicationProperties.AngelOneSubscriptionMode;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class AngelOneProtocolTypesTest {

    @Test
    void exchangeTypeCodesMatchWebSocketStreaming2Values() {
        assertEquals(1, AngelOneExchangeType.NSE_CM.code());
        assertEquals(2, AngelOneExchangeType.NSE_FO.code());
        assertEquals(3, AngelOneExchangeType.BSE_CM.code());
        assertEquals(4, AngelOneExchangeType.BSE_FO.code());
        assertEquals(5, AngelOneExchangeType.MCX_FO.code());
        assertEquals(7, AngelOneExchangeType.NCX_FO.code());
        assertEquals(13, AngelOneExchangeType.CDE_FO.code());
        assertEquals(Optional.of(AngelOneExchangeType.CDE_FO), AngelOneExchangeType.fromCode(13));
        assertTrue(AngelOneExchangeType.fromCode(6).isEmpty());
    }

    @Test
    void scripMasterSegmentsMapToExchangeTypesAndNcoIsUnsupported() {
        assertEquals(Optional.of(AngelOneExchangeType.NSE_FO), AngelOneExchangeType.fromScripMasterSegment("NFO"));
        assertEquals(Optional.of(AngelOneExchangeType.BSE_CM), AngelOneExchangeType.fromScripMasterSegment(" bse "));
        assertEquals(Optional.of(AngelOneExchangeType.CDE_FO), AngelOneExchangeType.fromScripMasterSegment("CDS"));
        assertEquals(Optional.of(AngelOneExchangeType.NCX_FO), AngelOneExchangeType.fromScripMasterSegment("NCDEX"));
        assertTrue(AngelOneExchangeType.fromScripMasterSegment("NCO").isEmpty());
        assertTrue(AngelOneExchangeType.fromScripMasterSegment(null).isEmpty());
        assertEquals("NSE", AngelOneExchangeType.CDE_FO.canonicalExchange());
        assertTrue(AngelOneExchangeType.CDE_FO.isCurrency());
        assertFalse(AngelOneExchangeType.NSE_CM.isCurrency());
    }

    @Test
    void compositeTokenMatchesRustDecoderAndRoundTrips() {
        AngelOneInstrumentKey key = AngelOneInstrumentKey.parse(AngelOneExchangeType.NSE_FO, "35213");
        // Rust angel-decoder: (exchange_type as u64) << 32 | token
        assertEquals((2L << 32) | 35213L, key.compositeToken());
        assertEquals(key, AngelOneInstrumentKey.fromCompositeToken(key.compositeToken()));
        assertEquals("35213", key.tokenString());
        assertNotEquals(AngelOneInstrumentKey.parse(AngelOneExchangeType.NSE_CM, "35213").compositeToken(),
                key.compositeToken());
    }

    @Test
    void tokenParsingRejectsNonCanonicalOrOutOfRangeTokens() {
        assertThrows(IllegalArgumentException.class, () -> AngelOneInstrumentKey.parse(AngelOneExchangeType.NCX_FO, "BARLEYJPR"));
        assertThrows(IllegalArgumentException.class, () -> AngelOneInstrumentKey.parse(AngelOneExchangeType.NSE_CM, "01"));
        assertThrows(IllegalArgumentException.class, () -> AngelOneInstrumentKey.parse(AngelOneExchangeType.NSE_CM, ""));
        assertThrows(IllegalArgumentException.class, () -> AngelOneInstrumentKey.parse(AngelOneExchangeType.NSE_CM, "4294967296"));
        assertThrows(IllegalArgumentException.class, () -> AngelOneInstrumentKey.fromCompositeToken(6L << 32));
        assertEquals(4294967295L, AngelOneInstrumentKey.parse(AngelOneExchangeType.NSE_CM, "4294967295").token());
    }

    @Test
    void subscriptionModesUseDocumentedCodesAndExcludeDepth() {
        assertEquals(1, AngelOneSubscriptionMode.parse("ltp").code());
        assertEquals(2, AngelOneSubscriptionMode.parse(" QUOTE ").code());
        assertEquals(3, AngelOneSubscriptionMode.parse("SNAP_QUOTE").code());
        assertThrows(IllegalArgumentException.class, () -> AngelOneSubscriptionMode.parse("DEPTH"));
    }

    @Test
    void liveFeedConfigurationValidation() {
        assertTrue(HistoricalTestProperties.create().isAngelOneLiveFeedConfigurationValid());
        assertTrue(AngelOneTestProperties.liveEnabled().isAngelOneLiveFeedConfigurationValid());

        AngelOne valid = AngelOneTestProperties.liveAngelOne(1, 1000, "QUOTE");
        assertFalse(props(copy(valid, "", valid.clientCode(), valid.pin(), valid.totpSecret(), 1, 1000, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), "T 1", valid.pin(), valid.totpSecret(), 1, 1000, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), valid.clientCode(), "", valid.totpSecret(), 1, 1000, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), valid.clientCode(), valid.pin(), "not-base32!", 1, 1000, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), valid.clientCode(), valid.pin(), valid.totpSecret(), 0, 1000, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), valid.clientCode(), valid.pin(), valid.totpSecret(), 4, 1000, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), valid.clientCode(), valid.pin(), valid.totpSecret(), 1, 1001, "QUOTE")));
        assertFalse(props(copy(valid, valid.apiKey(), valid.clientCode(), valid.pin(), valid.totpSecret(), 1, 1000, "DEPTH")));
        assertTrue(props(copy(valid, valid.apiKey(), valid.clientCode(), valid.pin(), "gezd gnbv-gy3t qojq==", 3, 1, "snap_quote")));
    }

    @Test
    void legacyThreeArgProviderConstructorDisablesAngelOne() {
        ApplicationProperties.Provider provider = HistoricalTestProperties.create().provider();
        assertFalse(provider.angelOne().liveFeedEnabled());
    }

    private static boolean props(AngelOne angelOne) {
        return AngelOneTestProperties.with(angelOne).isAngelOneLiveFeedConfigurationValid();
    }

    private static AngelOne copy(AngelOne base, String apiKey, String clientCode, String pin, String totp,
                                 int connections, int tokens, String mode) {
        return new AngelOne(true, apiKey, clientCode, pin, totp, base.apiBaseUrl(), base.websocketUrl(),
                connections, tokens, mode, base.instrumentsUrl(), base.clientLocalIp(), base.clientPublicIp(),
                base.macAddress());
    }
}
