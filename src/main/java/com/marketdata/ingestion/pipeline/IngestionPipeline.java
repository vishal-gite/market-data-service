package com.marketdata.ingestion.pipeline;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.parser.PacketDecoder;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
public class IngestionPipeline {

    private static final Logger log = LoggerFactory.getLogger(IngestionPipeline.class);

    private final IngestionRingBuffer ringBuffer;
    private final PacketDecoder decoder;
    private final MarketDataAdapter adapter;
    private final IngestionMetricsRecorder metrics;
    private final int workerCount;

    private ExecutorService executorService;
    private final List<IngestionWorker> workers = new ArrayList<>();

    public IngestionPipeline(
            IngestionRingBuffer ringBuffer,
            PacketDecoder decoder,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics,
            ApplicationProperties properties
    ) {
        this.ringBuffer = ringBuffer;
        this.decoder = decoder;
        this.adapter = adapter;
        this.metrics = metrics;
        this.workerCount = properties.ingestion().workerThreads();
    }

    @PostConstruct
    public synchronized void start() {
        log.info("Starting Ingestion Pipeline with {} worker threads", workerCount);
        executorService = Executors.newFixedThreadPool(workerCount, r -> {
            Thread t = new Thread(r, "IngestionPipeline-Worker");
            t.setPriority(Thread.MAX_PRIORITY); // High OS priority for market data processing
            return t;
        });

        for (int i = 0; i < workerCount; i++) {
            IngestionWorker worker = new IngestionWorker(ringBuffer, decoder, adapter, metrics);
            workers.add(worker);
            executorService.submit(worker);
        }
    }

    @PreDestroy
    public synchronized void stop() {
        log.info("Stopping Ingestion Pipeline workers...");
        for (IngestionWorker worker : workers) {
            worker.stop();
        }
        if (executorService != null) {
            executorService.shutdown();
        }
    }
}