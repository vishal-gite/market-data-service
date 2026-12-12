package com.marketdata.referencedata.rate;

import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;

/**
 * Validated-import and point-in-time lookup REST surface for risk-free rate reference data
 * (Task 2.7). No automated, officially-documented, zero-cost RBI API was established as
 * reliable for unattended production ingestion during this batch (see KNOWN_ISSUES.md); this
 * endpoint is therefore the supported ingestion path -- a validated manual/scripted import of
 * officially published RBI/Treasury Bill values -- per the mandate's explicit fallback
 * instruction.
 */
@RestController
@RequestMapping("/api/v1/reference-data/risk-free-rate")
public class RiskFreeRateController {

    private final RiskFreeRateService service;

    public RiskFreeRateController(RiskFreeRateService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<RiskFreeRateObservation> importObservation(@RequestBody RiskFreeRateImportRequest request) {
        return ResponseEntity.ok(service.importObservation(request));
    }

    @GetMapping("/{seriesId}")
    public ResponseEntity<RiskFreeRateLookupResult> resolveAsOf(
            @PathVariable String seriesId,
            @RequestParam(required = false) Instant asOf,
            @RequestParam(required = false, defaultValue = "PT168H") Duration maxAge
    ) {
        Instant effectiveAsOf = asOf == null ? Instant.now() : asOf;
        return ResponseEntity.ok(service.resolveAsOf(seriesId, effectiveAsOf, maxAge));
    }
    @GetMapping("/{seriesId}/latest-applicable")
    public ResponseEntity<RiskFreeRateLookupResult> resolveLatestApplicable(
            @PathVariable String seriesId,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate valuationDate,
            @RequestParam Instant knownBy,
            @RequestParam(defaultValue = "PT168H") Duration maxAge) {
        if (knownBy.isAfter(Instant.now()) || maxAge.isNegative() || maxAge.isZero()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.BAD_REQUEST, "Invalid pricing reference knowledge boundary or freshness");
        }
        return ResponseEntity.ok(service.resolveLatestApplicable(seriesId, valuationDate, knownBy, maxAge));
    }

    @GetMapping("/{seriesId}/observations/{date}")
    public ResponseEntity<RiskFreeRateLookupResult> resolveObservationAsOf(
            @PathVariable String seriesId, @PathVariable @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam Instant knownBy,
            @RequestParam(defaultValue = "PT168H") Duration maxAge) {
        if (knownBy.isAfter(Instant.now()) || maxAge.isNegative()) {
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.BAD_REQUEST, "Invalid exact observation knowledge boundary");
        }
        return ResponseEntity.ok(service.resolveObservationAsOf(seriesId, date, knownBy, maxAge));
    }
}
