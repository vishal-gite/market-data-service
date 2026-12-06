package com.marketdata.historical.lineage;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Batch 5.7: verifies {@link DatasetLineageController} delegates to the service with the
 * path-variable ids and returns its response as-is with a 200.
 */
class DatasetLineageControllerTest {

    private final DatasetLineageService lineageService = mock(DatasetLineageService.class);
    private final DatasetLineageController controller = new DatasetLineageController(lineageService);

    @Test
    void returnsServiceResponseWithOkStatus() {
        UUID datasetId = UUID.randomUUID();
        UUID revisionId = UUID.randomUUID();
        DatasetLineageService.DatasetLineageResponse expected = new DatasetLineageService.DatasetLineageResponse(
                datasetId, revisionId, 1, com.marketdata.historical.dataset.RevisionStatus.PUBLISHED,
                "hash-1", UUID.randomUUID(), 0, 0, List.of());
        when(lineageService.getLineage(datasetId, revisionId)).thenReturn(expected);

        ResponseEntity<DatasetLineageService.DatasetLineageResponse> response = controller.getLineage(datasetId, revisionId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isSameAs(expected);
        verify(lineageService).getLineage(datasetId, revisionId);
    }
}
