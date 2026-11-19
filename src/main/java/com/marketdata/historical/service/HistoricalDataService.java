package com.marketdata.historical.service;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.historical.model.BackfillAuditRecord;
import com.marketdata.historical.model.BackfillJobProgress;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface HistoricalDataService {
    UUID submitBackfillJob(long instrumentToken, String symbol, Instant from, Instant to, TimeFrame timeFrame, boolean isDerivative);
    Optional<BackfillJobProgress> getJobStatus(UUID jobId);
    boolean resumeBackfillJob(UUID jobId);
    boolean cancelBackfillJob(UUID jobId);
    BackfillAuditRecord getReconciliation(UUID jobId);
    List<CandleBar> fetchMissingGapSynchronously(long instrumentToken, Instant from, Instant to, boolean isDerivative);
}