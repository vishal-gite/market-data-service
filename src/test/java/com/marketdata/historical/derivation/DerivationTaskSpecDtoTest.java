package com.marketdata.historical.derivation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class DerivationTaskSpecDtoTest {

    @Test
    void roundTripsThroughJacksonPreservingAllFields() throws Exception {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        Instant start = Instant.parse("2024-06-10T03:45:00Z");
        Instant end = Instant.parse("2024-06-10T10:00:00Z");
        DerivationTaskSpecDto original = new DerivationTaskSpecDto(
                "NSE:RELIANCE", "KITE", "2024-06-10", start, end, List.of("PT3M", "PT5M"));

        String json = mapper.writeValueAsString(original);
        DerivationTaskSpecDto roundTripped = mapper.readValue(json, DerivationTaskSpecDto.class);

        assertThat(roundTripped.getCanonicalInstrumentId()).isEqualTo("NSE:RELIANCE");
        assertThat(roundTripped.getProvider()).isEqualTo("KITE");
        assertThat(roundTripped.getTradingDate()).isEqualTo("2024-06-10");
        assertThat(roundTripped.getSessionStart()).isEqualTo(start);
        assertThat(roundTripped.getSessionEnd()).isEqualTo(end);
        assertThat(roundTripped.getTargetTimeFrameCodes()).containsExactly("PT3M", "PT5M");
    }

    @Test
    void operationIdIsDeterministicForIdenticalScopeAndDiffersWhenScopeDiffers() {
        DerivationTaskSpecDto a = new DerivationTaskSpecDto(
                "NSE:RELIANCE", "KITE", "2024-06-10", Instant.EPOCH, Instant.EPOCH, List.of("PT5M"));
        DerivationTaskSpecDto b = new DerivationTaskSpecDto(
                "NSE:RELIANCE", "KITE", "2024-06-10", Instant.EPOCH, Instant.EPOCH, List.of("PT5M"));
        DerivationTaskSpecDto differentDate = new DerivationTaskSpecDto(
                "NSE:RELIANCE", "KITE", "2024-06-11", Instant.EPOCH, Instant.EPOCH, List.of("PT5M"));

        assertThat(a.operationId()).isEqualTo(b.operationId());
        assertThat(a.operationId()).isNotEqualTo(differentDate.operationId());
    }
}
