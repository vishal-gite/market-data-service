package com.marketdata.referencedata.rate;

import com.marketdata.referencedata.common.ReferenceValidationStatus;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RiskFreeRateServiceImplTest {

    private final RiskFreeRateRepository repository = mock(RiskFreeRateRepository.class);
    private final RiskFreeRateServiceImpl service = new RiskFreeRateServiceImpl(repository);

    private static RiskFreeRateImportRequest request(BigDecimal rate, String units) {
        Instant now = Instant.parse("2026-01-10T12:00:00Z");
        return new RiskFreeRateImportRequest(
                "INR_TBILL_91D", "RBI", "TBILL_91D", "INR", RateCategory.TBILL_YIELD, "91D",
                LocalDate.parse("2026-01-09"), LocalDate.parse("2026-01-09"), now, now,
                rate, units, "ANNUALIZED", "https://rbi.org.in/sample", "MANUAL_IMPORT_V1");
    }

    @Test
    void importWithRecognizedUnitsAndPlausibleRateIsMarkedValid() {
        when(repository.upsertRevision(any(), eq(ReferenceValidationStatus.VALID)))
                .thenAnswer(invocation -> null);
        service.importObservation(request(new BigDecimal("6.75"), "PERCENT_PER_ANNUM"));
        verify(repository).upsertRevision(any(), eq(ReferenceValidationStatus.VALID));
    }

    @Test
    void importWithUnrecognizedUnitsIsMarkedInvalidNotRejected() {
        service.importObservation(request(new BigDecimal("6.75"), "WEIRD_UNIT"));
        verify(repository).upsertRevision(any(), eq(ReferenceValidationStatus.INVALID));
    }

    @Test
    void importWithNegativeRateIsMarkedInvalid() {
        service.importObservation(request(new BigDecimal("-1"), "PERCENT_PER_ANNUM"));
        verify(repository).upsertRevision(any(), eq(ReferenceValidationStatus.INVALID));
    }

    @Test
    void importWithImplausiblyLargeRateIsMarkedInvalid() {
        service.importObservation(request(new BigDecimal("250"), "PERCENT_PER_ANNUM"));
        verify(repository).upsertRevision(any(), eq(ReferenceValidationStatus.INVALID));
    }

    @Test
    void resolveAsOfReturnsUnavailableWhenRepositoryHasNothing() {
        when(repository.findLatestAsOf(eq("INR_TBILL_91D"), any())).thenReturn(Optional.empty());
        RiskFreeRateLookupResult result = service.resolveAsOf("INR_TBILL_91D", Instant.now(), Duration.ofDays(7));
        assertThat(result.observation()).isEmpty();
    }

    @Test
    void resolveAsOfClassifiesOldObservationAsStale() {
        Instant availableAt = Instant.parse("2026-01-01T00:00:00Z");
        RiskFreeRateObservation observation = new RiskFreeRateObservation(
                "INR_TBILL_91D", "RBI", "TBILL_91D", "INR", RateCategory.TBILL_YIELD, "91D",
                LocalDate.parse("2025-12-31"), LocalDate.parse("2025-12-31"), availableAt, availableAt,
                new BigDecimal("6.5"), "PERCENT_PER_ANNUM", "ANNUALIZED", null, availableAt, 1,
                ReferenceValidationStatus.VALID, com.marketdata.referencedata.common.ReferenceAvailabilityStatus.AVAILABLE,
                "MANUAL_IMPORT_V1");
        when(repository.findLatestAsOf(eq("INR_TBILL_91D"), any())).thenReturn(Optional.of(observation));

        Instant asOf = availableAt.plus(Duration.ofDays(30));
        RiskFreeRateLookupResult result = service.resolveAsOf("INR_TBILL_91D", asOf, Duration.ofDays(7));

        assertThat(result.observation()).isPresent();
        assertThat(result.availabilityStatus()).isEqualTo(com.marketdata.referencedata.common.ReferenceAvailabilityStatus.STALE);
    }
}
