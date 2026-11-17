package com.marketdata.recovery.checkpoint;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface CheckpointRepository {
    void upsertBatch(Collection<StreamCheckpoint> checkpoints);
    Optional<StreamCheckpoint> findByToken(long instrumentToken);
    List<StreamCheckpoint> findAll();
}