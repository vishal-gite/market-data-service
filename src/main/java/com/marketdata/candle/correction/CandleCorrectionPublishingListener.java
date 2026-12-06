package com.marketdata.candle.correction;

import com.marketdata.candle.correction.outbox.CandleCorrectionOutboxDispatcher;
import com.marketdata.candle.model.CandleCorrectionRecord;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * AFTER_COMMIT "fast path" nudge for durable candle-correction publication
 * (rem-4.1).
 *
 * <p>{@link CandleCorrectionEngine} durably persists the correction's publish
 * intent to {@code candle_correction_outbox} inside the SAME database transaction
 * as the correction write itself, then publishes this Spring application event.
 * This listener only runs strictly after that transaction commits (Spring's
 * transaction-synchronization machinery), so it never fires for a correction that
 * was rolled back -- but the actual publish no longer depends on this listener
 * running at all: {@link CandleCorrectionOutboxDispatcher#sweepPending()} runs on
 * its own independent schedule and will find and publish the same outbox row even
 * if the process crashes before this listener executes. This listener exists
 * purely to make the common (non-crash) case low-latency rather than waiting for
 * the next sweep interval.</p>
 */
@Component
public class CandleCorrectionPublishingListener {

    private final CandleCorrectionOutboxDispatcher outboxDispatcher;

    public CandleCorrectionPublishingListener(CandleCorrectionOutboxDispatcher outboxDispatcher) {
        this.outboxDispatcher = outboxDispatcher;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onCandleCorrectionCommitted(CandleCorrectionRecord record) {
        outboxDispatcher.dispatchNow(record.correctionId());
    }
}
