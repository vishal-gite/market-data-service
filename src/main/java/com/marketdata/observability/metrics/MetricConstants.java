package com.marketdata.observability.metrics;

public final class MetricConstants {

    private MetricConstants() {}

    public static final String INGESTION_TICKS_TOTAL = "marketdata.pipeline.ticks.total";
    public static final String PIPELINE_STAGE_LATENCY = "marketdata.pipeline.stage.latency";
    public static final String END_TO_END_LATENCY = "marketdata.pipeline.e2e.latency";
    public static final String QUALITY_DROPS_TOTAL = "marketdata.pipeline.quality.drops";
    public static final String WEBSOCKET_RECONNECTS = "marketdata.connectivity.reconnects.total";
    // A3 remediation: an oversized fragmented WebSocket message was rejected (bounded
    // memory protection). Tagged by provider so Dhan/Angel One/Kite can be distinguished.
    public static final String WEBSOCKET_OVERSIZED_FRAMES_REJECTED_TOTAL = "marketdata.connectivity.oversized_frames.rejected.total";
    public static final String KAFKA_EGRESS_ERRORS = "marketdata.publishing.errors.total";
    public static final String SYSTEM_MEMORY_PRESSURE = "marketdata.system.memory.used.ratio";

    // Historical & Recovery Metrics
    public static final String HISTORICAL_API_REQUESTS_TOTAL = "marketdata.historical.requests.total";
    public static final String HISTORICAL_API_THROTTLED_TOTAL = "marketdata.historical.throttled.total";
    public static final String GAP_RECOVERY_BACKFILL_COUNT = "marketdata.recovery.backfill.bars.total";

    // Phase 4: Redis quote-cache persistence metrics
    public static final String REDIS_QUOTE_WRITE_FAILURES_TOTAL = "marketdata.persistence.redis.write.failures.total";
    public static final String REDIS_QUOTE_STALE_REJECTED_TOTAL = "marketdata.persistence.redis.stale.rejected.total";
    public static final String REDIS_QUOTE_WRITES_TOTAL = "marketdata.persistence.redis.writes.total";

    // E1: cross-stage reconciliation. These two counters close the two gaps identified in
    // docs/S1_PHASE_4_PERSISTENCE.md Sec.5 ("Kafka consumed count: no dedicated consumer-side
    // counter exists" / "TimescaleDB inserts: not currently aggregated into a running total").
    // Named "persistence.listener" rather than "kafka.consumed" because this in-process
    // PersistenceEventListener is fed by an in-JVM Spring ApplicationEvent published from the
    // normalization pipeline, not by a @KafkaListener -- it is the correct reuse point the
    // prior doc identified, but it must not be mislabeled as a Kafka-consumer-group metric.
    public static final String PERSISTENCE_LISTENER_EVENTS_TOTAL = "marketdata.persistence.listener.events.total";
    public static final String PERSISTENCE_DB_INSERTED_TOTAL = "marketdata.persistence.db.inserted.total";

    // Finding #3 remediation: marketdata.publishing.events.success/failed are each incremented
    // by three different publishers (tick, candle, candle-correction). Tagging by event_type
    // lets the reconciliation service compare the tick-only qualityPassed counter against the
    // tick-only slice of publish success/failure, instead of an aggregate that structurally
    // produces a false "gap" every time a candle or correction is also published.
    public static final String PUBLISHED_EVENT_TYPE_TAG = "event_type";
}