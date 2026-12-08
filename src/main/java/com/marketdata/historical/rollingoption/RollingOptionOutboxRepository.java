package com.marketdata.historical.rollingoption;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface RollingOptionOutboxRepository {

    List<RollingOptionOutboxEntry> claimBatch(int limit);

    Optional<RollingOptionOutboxEntry> claimByLogicalEventId(UUID logicalEventId);

    void markPublished(UUID logicalEventId);

    void markFailed(UUID logicalEventId, String error, int maxAttempts);
}
