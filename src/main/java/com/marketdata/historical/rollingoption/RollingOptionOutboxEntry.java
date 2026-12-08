package com.marketdata.historical.rollingoption;

import java.util.UUID;

/** A claimed row from {@code rolling_option_publication_outbox}, ready for Kafka dispatch. */
public record RollingOptionOutboxEntry(
        UUID logicalEventId,
        RollingOptionArchiveEvent payload,
        int attemptCount
) {
}
