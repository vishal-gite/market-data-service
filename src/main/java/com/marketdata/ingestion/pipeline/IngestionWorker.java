package com.marketdata.ingestion.pipeline;

import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.parser.PacketDecoder;
import com.marketdata.ingestion.routing.InstrumentPartitionRouter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single FIFO dispatcher thread: drains the bounded ingestion queue in strict
 * arrival order, decodes each envelope, and routes every resulting packet to its
 * deterministic per-instrument lane via {@link InstrumentPartitionRouter}.
 *
 * <p>Decode is intentionally single-threaded here. Decoding has repeatedly been
 * measured as far cheaper than the downstream work (validation, Kafka publish,
 * persistence), so making it single-threaded costs negligible throughput while
 * buying a critical correctness property for free: decode order == queue arrival
 * order == dispatch order into the partition router, which combined with each
 * lane's single-consumer FIFO processing guarantees deterministic per-instrument
 * ordering without a resequencing buffer. Downstream parallelism instead comes from
 * the N concurrent per-instrument lanes owned by the router.</p>
 *
 * <p><b>Batch exception isolation (mandate Section 3.3):</b> each envelope in a
 * drained batch is processed in its own try/catch. A failure in one envelope
 * (decode error, route rejection, unexpected exception) is recorded and the
 * envelope is skipped, but every other envelope in the batch - whether before or
 * after the failing one - is still processed. No envelope silently disappears
 * merely because it was already drained from the shared queue.</p>
 */
public class IngestionWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(IngestionWorker.class);
    private static final int BATCH_DRAIN_SIZE = 256;

    private final IngestionRingBuffer ringBuffer;
    private final PacketDecoder decoder;
    private final InstrumentPartitionRouter router;
    private final IngestionMetricsRecorder metrics;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public IngestionWorker(
            IngestionRingBuffer ringBuffer,
            PacketDecoder decoder,
            InstrumentPartitionRouter router,
            IngestionMetricsRecorder metrics
    ) {
        this.ringBuffer = ringBuffer;
        this.decoder = decoder;
        this.router = router;
        this.metrics = metrics;
    }

    @Override
    public void run() {
        log.info("Ingestion dispatcher thread started: {}", Thread.currentThread().getName());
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
                    processEnvelope(envelope);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Ingestion dispatcher thread interrupted");
                break;
            }
        }
        log.info("Ingestion dispatcher thread safely exited");
    }

    /**
     * Processes exactly one envelope end-to-end, isolated from the rest of the
     * batch. Any exception here is contained to this envelope only.
     */
    private void processEnvelope(RawPacketEnvelope envelope) {
        try {
            List<RawQuotePacket> packets = decoder.decode(envelope);

            for (RawQuotePacket packet : packets) {
                // route() never blocks indefinitely and never silently drops: a
                // false return means the lane was saturated past its submit
                // timeout, which route() itself records as an explicit metric.
                router.route(packet);
            }

            long processingLatencyMicros = (System.nanoTime() - envelope.ingressNanos()) / 1_000;
            metrics.recordPipelineLatency(processingLatencyMicros);
        } catch (Exception e) {
            log.error("Failed to process envelope (decode/route); remaining batch members are unaffected", e);
            metrics.recordEnvelopeProcessingFailure(e.getClass().getSimpleName());
        }
    }

    public void stop() {
        running.set(false);
    }
}
