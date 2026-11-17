package com.marketdata.recovery.replay;

public interface ReplayEngine {
    SpoolReplayResult drainAndReplayDiskSpool(boolean deleteAfterReplay);
    ReplayResult replayHistoricalWindow(ReplayRequest request);
}