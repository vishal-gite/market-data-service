package com.marketdata.recovery.reconciliation;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

public interface ReconciliationRepository {
    void saveReport(ReconciliationReport report);
    Optional<ReconciliationReport> findByTokenAndDate(long instrumentToken, LocalDate tradingDate);
    List<ReconciliationReport> findByTradingDate(LocalDate tradingDate);
}