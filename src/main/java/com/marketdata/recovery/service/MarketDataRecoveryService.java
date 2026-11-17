package com.marketdata.recovery.service;

import com.marketdata.recovery.gap.DataGapRecord;
import com.marketdata.recovery.reconciliation.ReconciliationReport;
import com.marketdata.recovery.replay.ReplayRequest;
import com.marketdata.recovery.replay.ReplayResult;
import com.marketdata.recovery.replay.SpoolReplayResult;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

public interface MarketDataRecoveryService {
    void runStartupCheckpointGapRecovery();
    DataGapRecord triggerManualGapRecovery(long instrumentToken, Instant from, Instant to);
    ReconciliationReport reconcileInstrumentForDate(long instrumentToken, LocalDate tradingDate);
    List<ReconciliationReport> reconcileAllActiveSubscriptions(LocalDate tradingDate);
    SpoolReplayResult triggerSpoolReplay(boolean deleteAfterReplay);
    ReplayResult triggerHistoricalStreamReplay(ReplayRequest request);
    List<DataGapRecord> getRecentDataGaps(int limit);
}