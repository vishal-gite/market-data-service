package com.marketdata.persistence.writer;

import com.marketdata.common.models.QuoteSnapshot;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Phase 4: latest-quote-per-instrument cache (L1 in-memory + L2 Redis), keyed by canonical
 * instrument id when the Phase 1 mapping is resolvable, falling back to the raw provider
 * token otherwise (same best-effort-with-fallback discipline as the Phase 3 Kafka
 * partitioning decision -- a mapping-cache miss must never block or drop a quote update).
 *
 * <p><b>Out-of-order protection:</b> an incoming update is rejected (never overwrites either
 * cache tier) when its {@link QuoteSnapshot#lastUpdated()} is not strictly after the
 * currently cached value's timestamp. The L1 check is a lock-free {@code ConcurrentHashMap}
 * compare-and-swap; the L2 Redis check is a single atomic Lua script (GET-compare-SET) so the
 * read-compare-write is never split across two round trips / racy under concurrent writers.
 *
 * <p><b>Reliability:</b> Redis is updated asynchronously off the tick hot path. A Redis
 * outage degrades to "L1-only, stale L2" rather than blocking ingestion or losing the
 * in-memory latest-quote state; failures are metered (not silently swallowed) and Lettuce's
 * own auto-reconnect handles connection recovery transparently.
 */
@Component
public class RedisQuoteCacheWriter {

    private static final Logger log = LoggerFactory.getLogger(RedisQuoteCacheWriter.class);
    private static final String REDIS_KEY_PREFIX = "mds:quote:";
    private static final String REDIS_TOKEN_NAMESPACE = "token:";
    private static final String TS_SUFFIX = ":ts";
    private static final Duration QUOTE_TTL = Duration.ofHours(18);
    private static final long FAILURE_LOG_THROTTLE_MILLIS = 30_000L;

    // Atomic GET-compare-SET: rejects the write (returns 0) when a strictly newer timestamp is
    // already stored, otherwise durably stores both the epoch-millis marker and the JSON quote
    // payload with a shared TTL in a single round trip.
    private static final byte[] CAS_SCRIPT = ("""
            local tsKey = KEYS[1]
            local dataKey = KEYS[2]
            local newTs = tonumber(ARGV[1])
            local ttlSeconds = ARGV[3]
            local existingTsRaw = redis.call('GET', tsKey)
            if existingTsRaw and tonumber(existingTsRaw) >= newTs then
                return 0
            end
            redis.call('SET', tsKey, ARGV[1], 'EX', ttlSeconds)
            redis.call('SET', dataKey, ARGV[2], 'EX', ttlSeconds)
            return 1
            """).getBytes(StandardCharsets.UTF_8);

    private final RedisTemplate<String, Object> redisTemplate;
    private final Executor virtualThreadExecutor;
    private final MarketDataMetricsFacade metricsFacade;
    private final StringRedisSerializer stringSerializer = new StringRedisSerializer();
    private final AtomicLong lastFailureLogMillis = new AtomicLong(0);

    // Ultra-fast L1 In-Memory Quote Cache (keyed by raw provider token: always present,
    // regardless of canonical-mapping resolution state).
    private final Map<Long, QuoteSnapshot> l1QuoteCache = new ConcurrentHashMap<>(4096);

    public RedisQuoteCacheWriter(
            RedisTemplate<String, Object> redisTemplate,
            @Qualifier("virtualThreadExecutor") Executor virtualThreadExecutor,
            MarketDataMetricsFacade metricsFacade
    ) {
        this.redisTemplate = redisTemplate;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.metricsFacade = metricsFacade;
    }

    public void updateQuoteCache(QuoteSnapshot snapshot) {
        long token = snapshot.instrumentToken();

        // 1. L1 In-Memory atomic compare-and-swap: never let an older/equal-timestamped
        // update replace a newer one (lock-free merge(), no explicit locking).
        AtomicBoolean accepted = new AtomicBoolean(true);
        l1QuoteCache.merge(token, snapshot, (existing, incoming) -> {
            if (!isStrictlyNewer(incoming, existing)) {
                accepted.set(false);
                return existing;
            }
            return incoming;
        });

        if (!accepted.get()) {
            metricsFacade.incrementRedisQuoteStaleRejected();
            log.debug("Rejected stale/out-of-order quote update for token {} (incoming={}, L1 unchanged)",
                    token, snapshot.lastUpdated());
            return;
        }

        // 2. Asynchronous L2 Redis update on a virtual thread; the tick hot path never
        // blocks on Redis availability or latency.
        virtualThreadExecutor.execute(() -> writeThroughToRedis(snapshot));
    }

    /** Batch variant: dispatches each snapshot through the same CAS path. No single-caller
     * use case currently produces true multi-key batches on the ingestion hot path (ticks
     * arrive one at a time from PersistenceEventListener); this is provided so a future
     * batch producer (e.g. snapshot replay/backfill) does not need to reimplement the CAS
     * semantics. Each key is still independently atomic; this is NOT a single pipelined
     * Redis round trip. */
    public void updateQuoteCacheBatch(List<QuoteSnapshot> snapshots) {
        if (snapshots == null || snapshots.isEmpty()) {
            return;
        }
        for (QuoteSnapshot snapshot : snapshots) {
            updateQuoteCache(snapshot);
        }
    }

    private boolean isStrictlyNewer(QuoteSnapshot incoming, QuoteSnapshot existing) {
        Instant incomingTs = incoming.lastUpdated();
        Instant existingTs = existing.lastUpdated();
        if (incomingTs == null) {
            return false;
        }
        if (existingTs == null) {
            return true;
        }
        return incomingTs.isAfter(existingTs);
    }

    private void writeThroughToRedis(QuoteSnapshot snapshot) {
        try {
            String baseKey = redisKeyFor(snapshot);
            byte[] dataKeyBytes = stringSerializer.serialize(baseKey);
            byte[] tsKeyBytes = stringSerializer.serialize(baseKey + TS_SUFFIX);
            @SuppressWarnings("unchecked")
            byte[] dataBytes = ((RedisSerializer<Object>) redisTemplate.getValueSerializer()).serialize(snapshot);
            byte[] tsArgBytes = stringSerializer.serialize(String.valueOf(snapshot.lastUpdated().toEpochMilli()));
            byte[] ttlArgBytes = stringSerializer.serialize(String.valueOf(QUOTE_TTL.toSeconds()));

            Long result = redisTemplate.execute((RedisCallback<Long>) connection ->
                    connection.scriptingCommands().eval(
                            CAS_SCRIPT, ReturnType.INTEGER, 2,
                            tsKeyBytes, dataKeyBytes, tsArgBytes, dataBytes, ttlArgBytes));

            if (result != null && result == 1L) {
                metricsFacade.incrementRedisQuoteWrites();
            } else {
                // Lost the race to a newer concurrent writer, or the key already held a newer
                // timestamp -- expected under concurrent updates, not a failure.
                metricsFacade.incrementRedisQuoteStaleRejected();
            }
        } catch (Exception e) {
            metricsFacade.incrementRedisQuoteWriteFailures();
            long now = System.currentTimeMillis();
            long last = lastFailureLogMillis.get();
            if (now - last > FAILURE_LOG_THROTTLE_MILLIS && lastFailureLogMillis.compareAndSet(last, now)) {
                log.warn("Redis quote cache L2 write failing for token {}: {} (further failures in the next {}s are suppressed; "
                                + "L1 in-memory state remains correct and this does not block ingestion)",
                        snapshot.instrumentToken(), e.getMessage(), FAILURE_LOG_THROTTLE_MILLIS / 1000);
            }
        }
    }

    private String redisKeyFor(QuoteSnapshot snapshot) {
        if (snapshot.canonicalInstrumentId() != null) {
            return REDIS_KEY_PREFIX + snapshot.canonicalInstrumentId();
        }
        return REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + snapshot.instrumentToken();
    }

    public Optional<QuoteSnapshot> getLatestQuote(long instrumentToken) {
        QuoteSnapshot l1 = l1QuoteCache.get(instrumentToken);
        if (l1 != null) {
            return Optional.of(l1);
        }

        try {
            // Token-only lookup: can only find token-namespaced L2 entries (no canonical id is
            // known by this caller). Canonical-keyed entries are only reachable via the L1
            // cache above or a canonical-id-aware lookup, which has no caller today.
            Object cached = redisTemplate.opsForValue().get(REDIS_KEY_PREFIX + REDIS_TOKEN_NAMESPACE + instrumentToken);
            if (cached instanceof QuoteSnapshot qs) {
                l1QuoteCache.put(instrumentToken, qs);
                return Optional.of(qs);
            }
        } catch (Exception e) {
            metricsFacade.incrementRedisQuoteWriteFailures();
            log.warn("Failed reading quote from Redis for token {}", instrumentToken, e);
        }
        return Optional.empty();
    }

    public Map<Long, QuoteSnapshot> getAllL1Quotes() {
        return l1QuoteCache;
    }
}