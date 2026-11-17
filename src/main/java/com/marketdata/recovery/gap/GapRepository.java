package com.marketdata.recovery.gap;

import java.util.List;

public interface GapRepository {
    void save(DataGapRecord record);
    List<DataGapRecord> findRecentGaps(int limit);
    List<DataGapRecord> findUnresolvedGaps();
}