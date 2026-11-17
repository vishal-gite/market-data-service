package com.marketdata.persistence.writer;

import com.marketdata.common.models.QuoteSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import org.springframework.beans.factory.annotation.Qualifier;

@Component
public class RedisQuoteCacheWriter {

    private static final Logger log = LoggerFactory.getLogger(RedisQuoteCacheWriter.class);
    private static final String REDIS_KEY_PREFIX = "mds:quote:";
    private static final Duration QUOTE_TTL = Duration.ofHours(18);

    private final RedisTemplate<String, Object> redisTemplate;
    private final Executor virtualThreadExecutor;

    // Ultra-fast L1 In-Memory Quote Cache
    private final Map<Long, QuoteSnapshot> l1QuoteCache = new ConcurrentHashMap<>(4096);

    public RedisQuoteCacheWriter(
            RedisTemplate<String, Object> redisTemplate,
            @Qualifier("virtualThreadExecutor") Executor virtualThreadExecutor
    ) {
        this.redisTemplate = redisTemplate;
        this.virtualThreadExecutor = virtualThreadExecutor;
    }

    public void updateQuoteCache(QuoteSnapshot snapshot) {
        long token = snapshot.instrumentToken();

        // 1. Immediate L1 In-Memory Update
        l1QuoteCache.put(token, snapshot);

        // 2. Asynchronous L2 Redis Update on Virtual Thread
        virtualThreadExecutor.execute(() -> {
            try {
                String redisKey = REDIS_KEY_PREFIX + token;
                redisTemplate.opsForValue().set(redisKey, snapshot, QUOTE_TTL);
            } catch (Exception e) {
                log.debug("Transient Redis quote cache update failure for token {}: {}", token, e.getMessage());
            }
        });
    }

    public Optional<QuoteSnapshot> getLatestQuote(long instrumentToken) {
        QuoteSnapshot l1 = l1QuoteCache.get(instrumentToken);
        if (l1 != null) {
            return Optional.of(l1);
        }

        try {
            Object cached = redisTemplate.opsForValue().get(REDIS_KEY_PREFIX + instrumentToken);
            if (cached instanceof QuoteSnapshot qs) {
                l1QuoteCache.put(instrumentToken, qs);
                return Optional.of(qs);
            }
        } catch (Exception e) {
            log.warn("Failed reading quote from Redis for token {}", instrumentToken, e);
        }
        return Optional.empty();
    }

    public Map<Long, QuoteSnapshot> getAllL1Quotes() {
        return l1QuoteCache;
    }
}