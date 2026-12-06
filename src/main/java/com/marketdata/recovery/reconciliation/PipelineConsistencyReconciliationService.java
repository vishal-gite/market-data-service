package com.marketdata.recovery.reconciliation;

import com.marketdata.observability.metrics.MetricConstants;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;

/**
 * E1: cross-stage reconciliation.
 *
 * <p>docs/S1_PHASE_4_PERSISTENCE.md Sec.5 scoped this out of Phase 4 with an explicit rationale
 * and a recommended design: reuse the Micrometer counters already recorded at each pipeline
 * stage (quality, publishing, Redis), add the two still-missing counters at their existing call
 * sites (persistence-listener fan-out, DB batch-insert), and periodically compare them -- rather
 * than building a new reconciliation datastore, topic, or service mesh. This class implements
 * exactly that recommended design and nothing more, per the mandate's instruction not to
 * introduce infrastructure beyond what the gap actually requires.
 *
 * <p>Expected, non-bug differences this class deliberately does NOT flag as discrepancies:
 * <ul>
 *   <li>{@code qualityQuarantined} and {@code qualityDuplicates} -- ticks correctly rejected
 *       before ever reaching the publish/persist stages.</li>
 *   <li>{@code publishDropped} (circuit-breaker open) and {@code publishFailed} (later spooled
 *       and replayed by {@code SpoolReplayEngine}, so not actually lost, just delayed).
 *       {@code publishSuccess}/{@code publishFailed} are read from the tick-tagged slice only
 *       (finding #3), since candle and candle-correction publishes share the same underlying
 *       Micrometer counter names but are not part of the tick-only {@code qualityPassed}
 *       accounting.</li>
 *   <li>{@code redisStaleRejected} -- an out-of-order update correctly rejected to preserve
 *       monotonicity, not a lost update.</li>
 *   <li>In-flight async batching lag between {@code persistenceListenerEvents} and
 *       {@code dbInserted}/{@code redisWrites} at any single instant (ticks sitting in the
 *       buffer, not yet flushed).</li>
 * </ul>
 *
 * <p>This is a read-only observability job: it never mutates data, never republishes, and never
 * blocks the hot path. It is unit-testable without a live Kafka/Redis/TimescaleDB because it only
 * reads already-registered Micrometer counters.
 */
@Service
public class PipelineConsistencyReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(PipelineConsistencyReconciliationService.class);

    private final MeterRegistry registry;
    private final double relativeGapTolerance;
    private final AtomicReference<PipelineConsistencySnapshot> lastSnapshot = new AtomicReference<>();

    public PipelineConsistencyReconciliationService(
            MeterRegistry registry,
            @Value("${marketdata.recovery.reconciliation.pipeline-gap-tolerance:0.01}") double relativeGapTolerance
    ) {
        this.registry = registry;
        this.relativeGapTolerance = relativeGapTolerance;
    }

    @Scheduled(fixedRateString = "${marketdata.recovery.reconciliation.pipeline-check-interval-ms:60000}")
    public void reconcilePipelineCounts() {
        PipelineConsistencySnapshot snapshot = computeSnapshot();
        lastSnapshot.set(snapshot);

        if (snapshot.hasSignificantUnexplainedGap(relativeGapTolerance)) {
            log.warn(
                    "Cross-stage pipeline reconciliation found an unexplained gap beyond tolerance: "
                            + "qualityPassed={}, publishSuccess={}, publishFailed={}, publishDropped={}, "
                            + "unexplainedPublishGap={}, persistenceListenerEvents={}, dbInserted={}, "
                            + "redisWrites={}, redisStaleRejected={}, unexplainedDbGap={}",
                    snapshot.qualityPassed(), snapshot.publishSuccess(), snapshot.publishFailed(),
                    snapshot.publishDropped(), snapshot.unexplainedPublishGap(),
                    snapshot.persistenceListenerEvents(), snapshot.dbInserted(),
                    snapshot.redisWrites(), snapshot.redisStaleRejected(), snapshot.unexplainedDbGap()
            );
        } else {
            log.debug("Cross-stage pipeline reconciliation within tolerance: {}", snapshot);
        }
    }

    public PipelineConsistencySnapshot computeSnapshot() {
        double qualityPassed = counterValue("marketdata.quality.ticks.passed");
        double qualityQuarantined = counterValue("marketdata.quality.ticks.quarantined");
        double qualityDuplicates = counterValue("marketdata.quality.ticks.duplicates");
        // Finding #3: marketdata.publishing.events.success/failed are shared by the tick,
        // candle, and candle-correction publishers. qualityPassed is a tick-only counter, so it
        // must be compared only against the tick-tagged slice of publish success/failure --
        // otherwise every candle/correction publish (which happens every minute as candles
        // close) manufactures a spurious, ever-growing "unexplained" gap.
        double publishSuccess = taggedCounterValue("marketdata.publishing.events.success", "tick");
        double publishFailed = taggedCounterValue("marketdata.publishing.events.failed", "tick");
        double publishDropped = counterValue("marketdata.publishing.events.dropped");
        double persistenceListenerEvents = counterValue(MetricConstants.PERSISTENCE_LISTENER_EVENTS_TOTAL);
        double dbInserted = counterValue(MetricConstants.PERSISTENCE_DB_INSERTED_TOTAL);
        double redisWrites = counterValue(MetricConstants.REDIS_QUOTE_WRITES_TOTAL);
        double redisStaleRejected = counterValue(MetricConstants.REDIS_QUOTE_STALE_REJECTED_TOTAL);

        // Every tick that passed quality must end up in exactly one of: published, failed
        // (spooled for later replay), or dropped (circuit breaker open). A nonzero residual here
        // means a tick vanished between the quality gate and the publisher with no accounting.
        double unexplainedPublishGap = qualityPassed - (publishSuccess + publishFailed + publishDropped);

        // Every tick handed to the persistence listener should eventually be committed to
        // TimescaleDB (directly or via spool-and-replay); a large negative residual means more
        // ticks reached the DB-write stage than were ever accounted for as inserted.
        double unexplainedDbGap = persistenceListenerEvents - dbInserted;

        return new PipelineConsistencySnapshot(
                Instant.now(), qualityPassed, qualityQuarantined, qualityDuplicates,
                publishSuccess, publishFailed, publishDropped, persistenceListenerEvents,
                dbInserted, redisWrites, redisStaleRejected, unexplainedPublishGap, unexplainedDbGap
        );
    }

    public PipelineConsistencySnapshot getLastSnapshot() {
        return lastSnapshot.get();
    }

    private double counterValue(String meterName) {
        var counter = registry.find(meterName).counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double taggedCounterValue(String meterName, String eventTypeTagValue) {
        var counter = registry.find(meterName)
                .tag(MetricConstants.PUBLISHED_EVENT_TYPE_TAG, eventTypeTagValue)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }
}
