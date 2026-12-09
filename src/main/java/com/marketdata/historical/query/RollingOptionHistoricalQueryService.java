package com.marketdata.historical.query;

import com.marketdata.historical.controller.exception.InvalidHistoricalRequestException;
import com.marketdata.historical.dhan.rollingoption.RollingOptionExpiryFlag;
import com.marketdata.historical.observability.HistoricalProcessingMetrics;
import com.marketdata.historical.rollingoption.RollingOptionIdentity;
import com.marketdata.instrument.model.OptionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;

/**
 * Part 5 (Prompt 5 of 5) / D1, closes KI-59: resolves a bounded historical rolling-option
 * observation query. Deliberately simpler than {@link HistoricalDatasetQueryService}: no {@code
 * ResearchDatasetRevision}-equivalent publication/pinning concept exists for rolling-option
 * data, and inventing one here would be the exact "new general-purpose research API framework"
 * the Prompt 5 mandate says not to introduce when existing mechanisms (this bounded, snapshot-
 * aware -- but not revision-pinned -- query path) satisfy the approved requirement. Callers who
 * need a specific historical snapshot may still pass one explicitly; absent that, the query
 * reads the table's current snapshot, which is the same "non-revision-pinned/live exploratory
 * query" behavior {@link IcebergHistoricalQueryReader} itself already supports for candles.
 */
@Service
public class RollingOptionHistoricalQueryService {

    private static final Logger log = LoggerFactory.getLogger(RollingOptionHistoricalQueryService.class);

    private final RollingOptionHistoricalQueryClient queryClient;
    private final HistoricalProcessingMetrics metrics;
    private final int maxRowsCap;
    private final int maxDateRangeDays;

    public RollingOptionHistoricalQueryService(
            RollingOptionHistoricalQueryClient queryClient,
            HistoricalProcessingMetrics metrics,
            @Value("${marketdata.historical.query.max-rows:10000}") int maxRowsCap,
            @Value("${marketdata.historical.query.max-date-range-days:400}") int maxDateRangeDays
    ) {
        this.queryClient = queryClient;
        this.metrics = metrics;
        this.maxRowsCap = maxRowsCap;
        this.maxDateRangeDays = maxDateRangeDays;
    }

    public RollingOptionHistoricalQueryOutcome query(
            String provider, String underlyingSecurityId, String exchangeSegment, String instrumentType,
            RollingOptionExpiryFlag expiryFlag, int expiryCode, String strike, OptionType optionType,
            int intervalMinutes, Instant from, Instant to, Long snapshotId, int maxRows
    ) {
        long startNanos = System.nanoTime();
        try {
            validateRequest(from, to, maxRows);
            String rollingSeriesId = RollingOptionIdentity.computeRollingSeriesId(
                    provider, underlyingSecurityId, exchangeSegment, instrumentType, expiryFlag, expiryCode,
                    strike, optionType, intervalMinutes).toString();
            int cappedMaxRows = Math.min(maxRows, maxRowsCap);
            RollingOptionHistoricalQueryOutcome outcome =
                    queryClient.query(rollingSeriesId, from, to, snapshotId, cappedMaxRows);
            metrics.recordQueryCompleted(System.nanoTime() - startNanos, outcome.rows().size());
            return outcome;
        } catch (RuntimeException e) {
            metrics.recordQueryFailed(System.nanoTime() - startNanos);
            throw e;
        }
    }

    private void validateRequest(Instant from, Instant to, int maxRows) {
        if (from == null || to == null) {
            throw new InvalidHistoricalRequestException("from/to are required");
        }
        if (!from.isBefore(to)) {
            throw new InvalidHistoricalRequestException("from must be strictly before to");
        }
        long days = Duration.between(from, to).toDays();
        if (days > maxDateRangeDays) {
            throw new InvalidHistoricalRequestException(
                    "Requested date range (" + days + " days) exceeds the maximum of " + maxDateRangeDays + " days");
        }
        if (maxRows <= 0) {
            throw new InvalidHistoricalRequestException("maxRows must be positive, got " + maxRows);
        }
    }
}
