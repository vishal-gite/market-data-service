package com.marketdata.candle.correction.outbox;

import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;

import java.util.UUID;

/**
 * A single claimed row from {@code candle_correction_outbox}, ready for
 * {@link CandleCorrectionOutboxDispatcher} to attempt publication.
 */
public record CandleCorrectionOutboxEntry(
        UUID correctionId,
        CandleCorrectionRecord payload,
        int attemptCount,
        UUID canonicalId,
        CandleBar finalizedCandle
) {
    public CandleCorrectionOutboxEntry(UUID correctionId, CandleCorrectionRecord payload, int attemptCount) {
        this(correctionId, payload, attemptCount, null, null);
    }
}
