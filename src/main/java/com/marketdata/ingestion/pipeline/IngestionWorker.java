package com.marketdata.ingestion.pipeline;

import com.marketdata.ingestion.adapter.MarketDataAdapter;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.parser.PacketDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public class IngestionWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(IngestionWorker.class);
    private static final int BATCH_DRAIN_SIZE = 256;

    private final IngestionRingBuffer ringBuffer;
    private final PacketDecoder decoder;
    private final MarketDataAdapter adapter;
    private final IngestionMetricsRecorder metrics;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public IngestionWorker(
            IngestionRingBuffer ringBuffer,
            PacketDecoder decoder,
            MarketDataAdapter adapter,
            IngestionMetricsRecorder metrics
    ) {
        this.ringBuffer = ringBuffer;
        this.decoder = decoder;
        this.adapter = adapter;
        this.metrics = metrics;
    }

    @Override
    public void run() {
        log.info("Ingestion worker thread started: {}", Thread.currentThread().getName());
        List<RawPacketEnvelope> batch = new ArrayList<>(BATCH_DRAIN_SIZE);

        while (running.get() || ringBuffer.size() > 0) {
            try {
                batch.clear();
                int drained = ringBuffer.drainTo(batch, BATCH_DRAIN_SIZE);

                if (drained == 0) {
                    // Micro-pause to avoid burning 100% CPU on idle market hours
                    Thread.sleep(1);
                    continue;
                }

                for (RawPacketEnvelope envelope : batch) {
                    long parseStartNanos = System.nanoTime();
                    List<RawQuotePacket> packets = decoder.decode(envelope);

                    for (RawQuotePacket packet : packets) {
                        metrics.recordPacketIngested(packet.tickType());
                        adapter.routeRawPacket(packet);
                    }

                    long processingLatencyMicros = (System.nanoTime() - envelope.ingressNanos()) / 1_000;
                    metrics.recordPipelineLatency(processingLatencyMicros);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Ingestion worker thread interrupted");
                break;
            } catch (Exception e) {
                log.error("Unexpected error in ingestion worker processing loop", e);
            }
        }
        log.info("Ingestion worker thread safely exited");
    }

    public void stop() {
        running.set(false);
    }
}