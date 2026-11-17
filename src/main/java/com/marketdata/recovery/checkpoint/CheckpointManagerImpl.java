package com.marketdata.recovery.checkpoint;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.persistence.entity.TickEntity;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class CheckpointManagerImpl implements CheckpointManager {

    private static final Logger log = LoggerFactory.getLogger(CheckpointManagerImpl.class);

    private final CheckpointRepository repository;
    private final Clock clock;
    private final String instanceId;

    private final Map<Long, StreamCheckpoint> checkpointCache = new ConcurrentHashMap<>(4096);
    private final Set<Long> dirtyTokens = ConcurrentHashMap.newKeySet(4096);

    public CheckpointManagerImpl(
            CheckpointRepository repository,
            Clock clock,
            @Value("${spring.application.name:market-data-service}") String appName
    ) {
        this.repository = repository;
        this.clock = clock;
        this.instanceId = appName + "-" + System.getenv().getOrDefault("HOSTNAME", "node-1");
    }

    @PostConstruct
    public void loadExistingCheckpoints() {
        List<StreamCheckpoint> existing = repository.findAll();
        for (StreamCheckpoint cp : existing) {
            checkpointCache.put(cp.instrumentToken(), cp);
        }
        log.info("Loaded {} stream checkpoints from database into memory", existing.size());
    }

    // NOTE: Checkpoint progress is intentionally NOT wired to raw tick/candle-finalized events.
    // Advancing a checkpoint only means "it is safe to skip gap recovery before this point", so it
    // must only move forward once the corresponding data is durably persisted (DB insert or disk
    // spool for ticks; DB insert for candles). Callers are AsyncTimescaleBatchWriter (post tick
    // batch persistence) and CandleWatermarkScheduler (post candle batch persistence).

    @Override
    public void recordTickProgress(NormalizedTick tick) {
        Instant tickTime = tick.exchangeTimestamp() != null ? tick.exchangeTimestamp() : tick.systemIngressTimestamp();
        applyTickCheckpointUpdate(tick.instrumentToken(), tickTime, tick.totalVolume(), tick.openInterest());
    }

    @Override
    public void recordTickProgress(TickEntity tick) {
        Instant tickTime = tick.exchangeTimestamp() != null ? tick.exchangeTimestamp() : tick.time();
        applyTickCheckpointUpdate(tick.instrumentToken(), tickTime, tick.volumeTraded(), tick.openInterest());
    }

    @Override
    public void recordTicksProgress(Collection<TickEntity> ticks) {
        if (ticks == null || ticks.isEmpty()) {
            return;
        }
        for (TickEntity tick : ticks) {
            recordTickProgress(tick);
        }
    }

    private void applyTickCheckpointUpdate(long token, Instant tickTime, Long volumeTraded, Long openInterest) {
        Instant now = clock.instant();

        checkpointCache.compute(token, (k, existing) -> {
            if (existing != null && tickTime.isBefore(existing.lastTickTime())) {
                return existing;
            }
            long cumulativeVolume = volumeTraded != null
                    ? volumeTraded
                    : existing != null ? existing.lastCumulativeVolume() : 0L;
            long resolvedOpenInterest = openInterest != null
                    ? openInterest
                    : existing != null ? existing.lastOpenInterest() : 0L;
            return new StreamCheckpoint(
                    token,
                    tickTime,
                    existing != null ? existing.lastCandleBucket() : null,
                    cumulativeVolume,
                    resolvedOpenInterest,
                    instanceId,
                    now
            );
        });
        dirtyTokens.add(token);
    }

    @Override
    public void recordCandleProgress(CandleBar candleBar) {
        long token = candleBar.instrumentToken();
        Instant now = clock.instant();

        checkpointCache.compute(token, (k, existing) -> {
            if (existing == null) {
                return new StreamCheckpoint(
                        token,
                        candleBar.bucketEndTime(),
                        candleBar.bucketStartTime(),
                        candleBar.volume(),
                        candleBar.openInterest(),
                        instanceId,
                        now
                );
            }
            return existing.withCandleBucket(candleBar.bucketStartTime(), now);
        });
        dirtyTokens.add(token);
    }

    @Override
    public Optional<StreamCheckpoint> getCheckpoint(long instrumentToken) {
        return Optional.ofNullable(checkpointCache.get(instrumentToken));
    }

    @Override
    public Map<Long, StreamCheckpoint> getAllCheckpoints() {
        return Collections.unmodifiableMap(checkpointCache);
    }

    @Override
    @PreDestroy
    public synchronized void flushDirtyCheckpoints() {
        if (dirtyTokens.isEmpty()) {
            return;
        }

        Map<Long, StreamCheckpoint> toFlush = new HashMap<>(dirtyTokens.size());
        for (Long token : dirtyTokens) {
            StreamCheckpoint cp = checkpointCache.get(token);
            if (cp != null) {
                toFlush.put(token, cp);
            }
        }

        if (!toFlush.isEmpty()) {
            try {
                repository.upsertBatch(toFlush.values());
                toFlush.forEach((token, flushedCheckpoint) -> {
                    dirtyTokens.remove(token);
                    if (checkpointCache.get(token) != flushedCheckpoint) {
                        dirtyTokens.add(token);
                    }
                });
                log.debug("Flushed {} dirty stream checkpoints to database", toFlush.size());
            } catch (Exception e) {
                log.error("Failed to flush stream checkpoints to database", e);
            }
        }
    }
}