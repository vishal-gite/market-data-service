package com.marketdata.historical.lineage;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Batch 5.7 read-only lineage endpoint. Authentication is already enforced globally (see
 * {@code WebSecurityConfig}).
 */
@RestController
@RequestMapping("/api/v1/historical/research-datasets/{datasetId}/revisions/{revisionId}/lineage")
public class DatasetLineageController {

    private final DatasetLineageService lineageService;

    public DatasetLineageController(DatasetLineageService lineageService) {
        this.lineageService = lineageService;
    }

    @GetMapping
    public ResponseEntity<DatasetLineageService.DatasetLineageResponse> getLineage(
            @PathVariable UUID datasetId, @PathVariable UUID revisionId
    ) {
        return ResponseEntity.ok(lineageService.getLineage(datasetId, revisionId));
    }
}
