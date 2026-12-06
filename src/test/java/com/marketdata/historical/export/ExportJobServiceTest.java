package com.marketdata.historical.export;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ExportJobServiceTest {

    private ExportJobRepository repository;
    private ExportJobService service;

    private final UUID jobId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        repository = mock(ExportJobRepository.class);
        service = new ExportJobService(repository);
    }

    @Test
    void submitOrReturnExistingDelegatesToInsertPending() {
        UUID datasetId = UUID.randomUUID();
        UUID revisionId = UUID.randomUUID();
        UUID instrumentId = UUID.randomUUID();
        Instant from = Instant.parse("2024-01-01T00:00:00Z");
        Instant to = Instant.parse("2024-01-02T00:00:00Z");
        ExportJob expected = sampleJob();
        when(repository.insertPending(datasetId, revisionId, instrumentId, "1m", from, to, "key-1"))
                .thenReturn(expected);

        ExportJob result = service.submitOrReturnExisting(datasetId, revisionId, instrumentId, "1m", from, to, "key-1");

        assertEquals(expected, result);
    }

    @Test
    void tryStartRunningDelegatesToMarkRunning() {
        when(repository.markRunning(jobId)).thenReturn(true);
        assertTrue(service.tryStartRunning(jobId));

        when(repository.markRunning(jobId)).thenReturn(false);
        assertFalse(service.tryStartRunning(jobId));
    }

    @Test
    void completeThrowsWhenRepositoryReportsNoRunningRow() {
        when(repository.markCompleted(eq(jobId), anyString(), any(), anyLong(), anyLong(), anyBoolean(), any(), any()))
                .thenReturn(false);

        assertThrows(IllegalStateException.class, () ->
                service.complete(jobId, "key", 1L, 10, 100, false, "url", Instant.now()));
    }

    @Test
    void completeSucceedsWhenRepositoryReportsRowUpdated() {
        when(repository.markCompleted(eq(jobId), anyString(), any(), anyLong(), anyLong(), anyBoolean(), any(), any()))
                .thenReturn(true);

        service.complete(jobId, "key", 1L, 10, 100, false, "url", Instant.now());

        verify(repository).markCompleted(eq(jobId), eq("key"), eq(1L), eq(10L), eq(100L), eq(false), eq("url"), any());
    }

    @Test
    void failThrowsWhenRepositoryReportsNoRunningRow() {
        when(repository.markFailed(jobId, "boom")).thenReturn(false);

        assertThrows(IllegalStateException.class, () -> service.fail(jobId, "boom"));
    }

    @Test
    void findByIdDelegatesToRepository() {
        when(repository.findById(jobId)).thenReturn(Optional.of(sampleJob()));

        assertTrue(service.findById(jobId).isPresent());
    }

    private ExportJob sampleJob() {
        return new ExportJob(jobId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), "1m",
                Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"),
                ExportJobStatus.PENDING, "key-1", null, null, null, null, null, null, null, null,
                Instant.now(), null, null);
    }
}
