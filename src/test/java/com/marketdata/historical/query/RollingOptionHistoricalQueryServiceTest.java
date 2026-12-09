package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import com.marketdata.historical.rollingoption.RollingOptionIdentity;
import com.marketdata.instrument.model.OptionType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: covers {@link RollingOptionHistoricalQueryService}'s
 * own responsibilities -- request validation, deterministic {@code rollingSeriesId} resolution
 * via {@link RollingOptionIdentity}, delegation to the query client and max-rows capping.
 */
class RollingOptionHistoricalQueryServiceTest {

    private RollingOptionHistoricalQueryClient queryClient;
    private HistoricalProcessingMetrics metrics;
    private RollingOptionHistoricalQueryService service;

    @BeforeEach
    void setUp() {
        queryClient = mock(RollingOptionHistoricalQueryClient.class);
        metrics = mock(HistoricalProcessingMetrics.class);
        service = new RollingOptionHistoricalQueryService(queryClient, metrics, 10000, 400);
    }

    @Test
    void computesDeterministicRollingSeriesIdAndDelegatesToClient() {
        String expectedSeriesId = RollingOptionIdentity.computeRollingSeriesId(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0,
                "ATM", OptionType.CE, 5).toString();

        RollingOptionHistoricalQueryOutcome mockOutcome = new RollingOptionHistoricalQueryOutcome(List.of(), false, 42L);
        when(queryClient.query(eq(expectedSeriesId), any(), any(), isNull(), anyInt()))
                .thenReturn(mockOutcome);

        RollingOptionHistoricalQueryOutcome result = service.query(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5,
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), null, 500);

        assertThat(result).isSameAs(mockOutcome);
        verify(queryClient).query(expectedSeriesId,
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), null, 500);
    }

    @Test
    void capsMaxRowsAtConfiguredCeiling() {
        when(queryClient.query(any(), any(), any(), any(), anyInt()))
                .thenReturn(new RollingOptionHistoricalQueryOutcome(List.of(), false, null));

        service.query("DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5,
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), null, 999999);

        verify(queryClient).query(any(), any(), any(), any(), eq(10000));
    }

    @Test
    void throwsInvalidRequestWhenFromIsNotBeforeTo() {
        assertThatThrownBy(() -> service.query(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5,
                Instant.parse("2024-01-03T00:00:00Z"), Instant.parse("2024-01-02T00:00:00Z"), null, 500))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }

    @Test
    void throwsInvalidRequestWhenDateRangeExceedsMax() {
        assertThatThrownBy(() -> service.query(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5,
                Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2024-01-01T00:00:00Z"), null, 500))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }

    @Test
    void throwsInvalidRequestWhenMaxRowsNotPositive() {
        assertThatThrownBy(() -> service.query(
                "DHAN", "13", "NSE_FNO", "OPTIDX", RollingOptionExpiryFlag.WEEK, 0, "ATM", OptionType.CE, 5,
                Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-03T00:00:00Z"), null, 0))
                .isInstanceOf(InvalidHistoricalRequestException.class);
    }
}
