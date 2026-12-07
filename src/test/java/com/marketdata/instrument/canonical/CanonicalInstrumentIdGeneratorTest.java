package com.marketdata.instrument.canonical;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.marketdata.instrument.model.OptionType;

/**
 * B1.03 regression coverage: confirms the deterministic canonical-id derivation genuinely
 * distinguishes every identity dimension the cross-provider/historical-isolation mandate calls
 * out -- CE vs PE, different strikes/expiries/underlyings, and different exchanges/segments --
 * so that two instruments which merely happen to share a provider-specific numeric token (e.g.
 * after contract expiry and token reuse) can never collide into the same canonical identity.
 */
class CanonicalInstrumentIdGeneratorTest {

    private static CanonicalInstrumentAttributes option(
            String underlying, LocalDate expiry, BigDecimal strike, OptionType type, String exchange, String segment) {
        return new CanonicalInstrumentAttributes(
                InstrumentClass.OPTION, underlying, expiry, strike, type,
                exchange, segment, 50, BigDecimal.valueOf(0.05),
                underlying + expiry + strike + type, null, expiry);
    }

    @Test
    void sameAttributesProduceTheSameCanonicalId() {
        CanonicalInstrumentAttributes a = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");
        CanonicalInstrumentAttributes b = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");

        assertThat(CanonicalInstrumentIdGenerator.generate(a)).isEqualTo(CanonicalInstrumentIdGenerator.generate(b));
    }

    // CE and PE contracts with otherwise identical identifying attributes.
    @Test
    void ceAndPeWithIdenticalStrikeAndExpiryProduceDifferentCanonicalIds() {
        CanonicalInstrumentAttributes ce = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");
        CanonicalInstrumentAttributes pe = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.PE, "NFO", "NFO-OPT");

        assertThat(CanonicalInstrumentIdGenerator.generate(ce)).isNotEqualTo(CanonicalInstrumentIdGenerator.generate(pe));
    }

    // Same strike and expiry across different underlying instruments (e.g. a provider token
    // reused for a different underlying's contract after the original expired).
    @Test
    void sameStrikeAndExpiryAcrossDifferentUnderlyingsProduceDifferentCanonicalIds() {
        CanonicalInstrumentAttributes niftyLeg = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");
        CanonicalInstrumentAttributes bankNiftyLeg = option("BANKNIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");

        assertThat(CanonicalInstrumentIdGenerator.generate(niftyLeg)).isNotEqualTo(CanonicalInstrumentIdGenerator.generate(bankNiftyLeg));
    }

    // Provider token reuse across an expired contract and a newly listed one: a later expiry
    // with otherwise-identical attributes is a genuinely different contract.
    @Test
    void differentExpiriesForTheSameStrikeAndUnderlyingProduceDifferentCanonicalIds() {
        CanonicalInstrumentAttributes expired = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");
        CanonicalInstrumentAttributes reissued = option("NIFTY", LocalDate.of(2025, 1, 30), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");

        assertThat(CanonicalInstrumentIdGenerator.generate(expired)).isNotEqualTo(CanonicalInstrumentIdGenerator.generate(reissued));
    }

    // Different exchanges or market segments sharing an otherwise-identical description.
    @Test
    void differentExchangesOrSegmentsProduceDifferentCanonicalIds() {
        CanonicalInstrumentAttributes nfo = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");
        CanonicalInstrumentAttributes otherExchange = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "BFO", "NFO-OPT");
        CanonicalInstrumentAttributes otherSegment = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-FUT");

        UUID nfoId = CanonicalInstrumentIdGenerator.generate(nfo);
        assertThat(nfoId).isNotEqualTo(CanonicalInstrumentIdGenerator.generate(otherExchange));
        assertThat(nfoId).isNotEqualTo(CanonicalInstrumentIdGenerator.generate(otherSegment));
    }

    @Test
    void differentStrikesForOtherwiseIdenticalAttributesProduceDifferentCanonicalIds() {
        CanonicalInstrumentAttributes strikeA = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(22000), OptionType.CE, "NFO", "NFO-OPT");
        CanonicalInstrumentAttributes strikeB = option("NIFTY", LocalDate.of(2024, 12, 26), BigDecimal.valueOf(23000), OptionType.CE, "NFO", "NFO-OPT");

        assertThat(CanonicalInstrumentIdGenerator.generate(strikeA)).isNotEqualTo(CanonicalInstrumentIdGenerator.generate(strikeB));
    }
}
