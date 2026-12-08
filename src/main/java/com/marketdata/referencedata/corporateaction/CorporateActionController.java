package com.marketdata.referencedata.corporateaction;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/**
 * Validated-import and point-in-time query REST surface for corporate action reference
 * data (Task 2.11). No automated, reliably-available-without-cost NSE/BSE corporate-action
 * feed was established during this batch (see KNOWN_ISSUES.md); this endpoint is the
 * supported ingestion path -- a validated manual/scripted import.
 */
@RestController
@RequestMapping("/api/v1/reference-data/corporate-actions")
public class CorporateActionController {

    private final CorporateActionRepository repository;

    public CorporateActionController(CorporateActionRepository repository) {
        this.repository = repository;
    }

    @PostMapping
    public ResponseEntity<CorporateAction> importAction(@RequestBody CorporateActionImportRequest request) {
        return ResponseEntity.ok(repository.upsertRevision(request));
    }

    @DeleteMapping("/{canonicalInstrumentId}/{actionType}")
    public ResponseEntity<Void> cancel(
            @PathVariable UUID canonicalInstrumentId,
            @PathVariable CorporateActionType actionType,
            @RequestParam(required = false) LocalDate exDate
    ) {
        repository.cancel(canonicalInstrumentId, actionType, exDate);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/{canonicalInstrumentId}")
    public ResponseEntity<List<CorporateAction>> findActiveAsOf(
            @PathVariable UUID canonicalInstrumentId,
            @RequestParam(required = false) Instant asOf
    ) {
        Instant effectiveAsOf = asOf == null ? Instant.now() : asOf;
        return ResponseEntity.ok(repository.findActiveAsOf(canonicalInstrumentId, effectiveAsOf));
    }
}
