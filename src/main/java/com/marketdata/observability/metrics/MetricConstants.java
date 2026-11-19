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
}