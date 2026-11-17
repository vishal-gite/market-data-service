package com.marketdata.recovery.checkpoint;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.persistence.entity.TickEntity;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;

public interface CheckpointManager {
    /**
     * Advances the in-memory checkpoint from a tick that has NOT yet been confirmed durable.
     * Exposed for direct/unit testing of checkpoint arithmetic only; production code must not
     * call this for ticks still pending persistence. Use {@link #recordTicksProgress(Collection)}
     * once a batch has been confirmed durably written (DB insert or disk spool).
     */
    void recordTickProgress(NormalizedTick tick);

    /**
     * Advances the checkpoint for a single tick that has already been confirmed durably
     * persisted (TimescaleDB insert succeeded, or the tick was durably spooled to disk for
     * later replay by {@code SpoolReplayEngine}).
     */
    void recordTickProgress(TickEntity tick);

    /**
     * Advances the checkpoint for a batch of ticks that have already been confirmed durably
     * persisted. Must only be invoked after the corresponding batch write (DB or disk spool)
     * has succeeded; never call this before durability is confirmed.
     */
    void recordTicksProgress(Collection<TickEntity> ticks);

    /**
     * Advances the candle-bucket checkpoint for a candle bar that has already been confirmed
     * durably persisted to TimescaleDB. Must not be called merely because a candle was finalized
     * in-memory; finalized bars are evicted from the in-memory buffer and are not recoverable if
     * the subsequent persistence call fails.
     */
    void recordCandleProgress(CandleBar candleBar);
    Optional<StreamCheckpoint> getCheckpoint(long instrumentToken);
    Map<Long, StreamCheckpoint> getAllCheckpoints();
    void flushDirtyCheckpoints();
}