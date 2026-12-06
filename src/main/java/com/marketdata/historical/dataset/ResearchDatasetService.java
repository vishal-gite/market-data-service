package com.marketdata.historical.dataset;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * Resolves the durable {@link ResearchDataset} scope row for a given
 * (instrumentScope, timeframeSet, providerScope) triple, get-or-create semantics keyed on the
 * deterministic {@link DatasetKeyGenerator} hash. See
 * {@code docs/service-1-phase5/DATABASE_AND_KAFKA_CONTRACTS.md} section 1.
 */
@Service
public class ResearchDatasetService {

    private final ResearchDatasetRepository repository;
    private final ObjectMapper objectMapper;

    public ResearchDatasetService(ResearchDatasetRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    public ResearchDataset getOrCreate(Map<String, Object> instrumentScope, List<String> timeframeSet,
            String providerScope) {
        String datasetKey = DatasetKeyGenerator.generate(objectMapper, instrumentScope, timeframeSet, providerScope);
        return repository.getOrCreate(datasetKey, instrumentScope, timeframeSet, providerScope);
    }
}
