package com.marketdata.ingestion.pipeline;

import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class BackpressureHandler {

    private static final Logger log = LoggerFactory.getLogger(BackpressureHandler.class);

    public void evaluateBufferHealth(IngestionRingBuffer buffer) {
        int currentSize = buffer.size();
        int capacity = buffer.capacity();
        double utilization = ((double) currentSize / capacity) * 100.0;

        if (utilization > 80.0) {
            log.warn("CRITICAL BACKPRESSURE: Ingestion buffer utilization is at {:.2f}% ({}/{})",
                    utilization, currentSize, capacity);
        }
    }
}