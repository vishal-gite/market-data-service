package com.marketdata.referencedata.indexcatalog;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

import java.util.List;

/**
 * Discovery surface for Service 2/3 so reference indices (India VIX, NIFTY 50, ...) can be
 * identified deterministically instead of guessing from trading-symbol text (Task 2.6).
 * Entries here are seeded automatically from the configured benchmark universe by
 * {@link ReferenceIndexCatalogSeederImpl}; this controller is read-only.
 */
@RestController
@RequestMapping("/api/v1/reference-data/index-catalog")
public class ReferenceIndexCatalogController {

    private final ReferenceIndexCatalogRepository repository;

    public ReferenceIndexCatalogController(ReferenceIndexCatalogRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public ResponseEntity<List<ReferenceIndexCatalogEntry>> findAll() {
        return ResponseEntity.ok(repository.findAll());
    }

    @GetMapping("/{referenceCode}")
    public ResponseEntity<ReferenceIndexCatalogEntry> findByReferenceCode(@PathVariable String referenceCode) {
        return repository.findByReferenceCode(referenceCode)
                .map(ResponseEntity::ok)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "No reference index catalog entry for code " + referenceCode));
    }
}
