package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dataset.ResearchDatasetConstituent;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Scope-resolution/snapshot-pin correctness now lives in {@link RevisionSnapshotResolverTest};
 * this class covers {@link HistoricalDatasetQueryService}'s own responsibilities: request
 * validation, delegating to the resolver and query client, the empty-scope short-circuit, and
 * the defensive "subprocess must honor the pin" check.
 */
class HistoricalDatasetQueryServiceTest {

    private RevisionSnapshotResolver snapshotResolver;
    private IcebergHistoricalQueryClient queryClient;
    private HistoricalProcessingMetrics metrics;
    private HistoricalDatasetQueryService service;

    private final UUID datasetId = UUID.randomUUID();
    private final UUID revisionId = UUID.randomUUID();
    private final UUID instrumentId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        snapshotResolver = mock(RevisionSnapshotResolver.class);
        queryClient = mock(IcebergHistoricalQueryClient.class);
        metrics = mock(HistoricalProcessingMetrics.class);
        service = new HistoricalDatasetQueryService(snapshotResolver, queryClient, metrics, 10000, 400);
    }

    private ResearchDatasetConstituent anyConstituent() {
        return new ResearchDatasetConstituent(
                1L, revisionId, 123L, instrumentId, "1m", java.time.LocalDate.of(2024, 1, 2),
                com.marketdata.historical.dataset.ConstituentAvailabilityStatus.AVAILABLE,
                UUID.randomUUID(), null, 375);
    }

    @Test
    void resolvesPinnedSnapshotAndDelegatesToClient() {
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(anyConstituent()), 777L));
        HistoricalCandleQueryOutcome mockOutcome = new HistoricalCandleQueryOutcome(List.of(), false, 777L);
        when(queryClient.query(eq(instrumentId.toString()), eq("1m"), any(), any(), eq(777L), anyInt()))
                .thenReturn(mockOutcome);

        HistoricalCandleQueryOutcome result = service.query(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), 500);

        assertThat(result).isSameAs(mockOutcome);
        verify(queryClient).query(instrumentId.toString(), "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), 777L, 500);
    }

    @Test
    void returnsEmptyWithoutCallingClientWhenNoConstituentsMatchScope() {
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(), null));

        HistoricalCandleQueryOutcome result = service.query(
                datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), 500);

        assertThat(result.rows()).isEmpty();
        assertThat(result.resolvedSnapshotId()).isNull();
        verify(queryClient, never()).query(anyString(), anyString(), any(), any(), any(), anyInt());
    }

    @Test
    void throwsInvalidRequestWhenFromIsNotBeforeTo() {
        assertThatThrownBy(() -> service.query(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-03T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"), 500))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }

    @Test
    void throwsInvalidRequestWhenDateRangeExceedsMax() {
        assertThatThrownBy(() -> service.query(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2024-01-01T00:00:00Z"), 500))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }

    @Test
    void throwsIcebergQueryFailedWhenSubprocessDoesNotHonorPin() {
        when(snapshotResolver.resolve(eq(datasetId), eq(revisionId), eq(instrumentId), eq("1m"), any(), any()))
                .thenReturn(new RevisionSnapshotResolver.Resolution(List.of(anyConstituent()), 777L));
        when(queryClient.query(eq(instrumentId.toString()), eq("1m"), any(), any(), eq(777L), anyInt()))
                .thenReturn(new HistoricalCandleQueryOutcome(List.of(), false, 999L));

        assertThatThrownBy(() -> service.query(datasetId, revisionId, instrumentId, "1m",
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), 500))
                .isInstanceOf(IcebergQueryFailedException.class);
    }

    private static <T> T any() {
        return org.mockito.ArgumentMatchers.any();
    }
}
