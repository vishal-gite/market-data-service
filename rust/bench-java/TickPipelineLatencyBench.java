import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.normalization.mapper.DefaultTickNormalizationMapper;
import com.marketdata.normalization.mapper.DepthNormalizationMapper;
import com.marketdata.normalization.mapper.TickNormalizationMapper;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.SegmentPriceUnitConverter;
import com.marketdata.normalization.unit.VolumeAndOiNormalizer;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/**
 * Standalone (no Spring context, no Docker/Kafka/Postgres required), std-only latency/throughput
 * harness for the in-JVM decode -> normalize hot path: {@link KiteBinaryPacketDecoder#decode} then
 * {@link DefaultTickNormalizationMapper#mapToNormalizedEvent}. Both stages are pure/stateless
 * (no I/O, no shared mutable state), so they can be wired up exactly as production does without a
 * Spring context, giving a faithful per-event latency measurement for this slice of the pipeline.
 *
 * Scope note (honest limitation, per docs/10-performance/PERFORMANCE_CHARACTERISTICS.md): this
 * harness does NOT cover quality validation, candle aggregation, Kafka publish serialization, or
 * TimescaleDB/Redis persistence -- those stages have stateful collaborators (repositories, Kafka
 * templates, windowed in-memory state) that require either a live broker/DB or carefully-scoped
 * test doubles, and bundling them here would risk silently misrepresenting a benchmark as more
 * complete than it is. Treat the numbers below as directional evidence for the decode+normalize
 * slice only, not as an end-to-end pipeline SLA.
 *
 * Run (after `mvnw package -DskipTests` and `mvnw dependency:build-classpath
 * "-Dmdep.outputFile=target/cp.txt"`, same as DecodeBench):
 *   javac -cp target/classes -d rust/bench-java rust/bench-java/TickPipelineLatencyBench.java
 *   java -cp "target/classes;rust/bench-java;$(Get-Content target/cp.txt -Raw)" TickPipelineLatencyBench
 */
public final class TickPipelineLatencyBench {

    private static final Instrument NIFTY_FUT = new Instrument(
            256265L,
            UUID.randomUUID(),
            256265L,
            "NIFTY24DECFUT",
            "NIFTY FUTURES",
            BigDecimal.valueOf(22000),
            BigDecimal.valueOf(0.05),
            50,
            InstrumentType.FUT,
            "NFO-FUT",
            "NSE",
            true
    );

    private static byte[] fullPacket(int token) {
        ByteBuffer buf = ByteBuffer.allocate(184).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(token);
        buf.putInt(12345);
        buf.putInt(12);
        buf.putInt(12000);
        buf.putInt(750);
        buf.putInt(400);
        buf.putInt(350);
        buf.putInt(11000);
        buf.putInt(13000);
        buf.putInt(10000);
        buf.putInt(10500);
        buf.putInt((int) Instant.now().getEpochSecond());
        buf.putInt(900);
        buf.putInt(1000);
        buf.putInt(800);
        buf.putInt((int) Instant.now().getEpochSecond());
        for (int i = 0; i < 10; i++) {
            int qty = (i < 5) ? (12 + i) : (20 + i);
            buf.putInt(qty);
            buf.putInt(12300 + i);
            buf.putShort((short) (2 + i));
            buf.putShort((short) 0);
        }
        return buf.array();
    }

    private static byte[] frameOf(int n) {
        byte[][] packets = new byte[n][];
        int total = 2;
        for (int i = 0; i < n; i++) {
            packets[i] = fullPacket(256265 + i);
            total += 2 + packets[i].length;
        }
        ByteBuffer out = ByteBuffer.allocate(total).order(ByteOrder.BIG_ENDIAN);
        out.putShort((short) n);
        for (byte[] p : packets) {
            out.putShort((short) p.length);
            out.put(p);
        }
        return out.array();
    }

    private static double percentile(long[] sortedNanos, double pct) {
        int idx = (int) Math.ceil(pct * sortedNanos.length) - 1;
        idx = Math.max(0, Math.min(sortedNanos.length - 1, idx));
        return sortedNanos[idx] / 1000.0; // microseconds
    }

    private static void runAt(
            String label,
            int targetEventsPerSecond,
            int totalEvents,
            KiteBinaryPacketDecoder decoder,
            TickNormalizationMapper mapper
    ) {
        byte[] singlePacketFrame = frameOf(1);
        long[] latenciesNanos = new long[totalEvents];
        Instant ingressTime = Instant.now();

        // Target inter-event spacing to emulate sustained load at the requested rate, rather than
        // an unthrottled tight loop (which would only measure max single-threaded throughput, not
        // latency behavior under a specific sustained arrival rate as the mandate requests).
        long targetIntervalNanos = 1_000_000_000L / targetEventsPerSecond;
        long nextDeadline = System.nanoTime();

        for (int i = 0; i < totalEvents; i++) {
            long now = System.nanoTime();
            if (now < nextDeadline) {
                // Busy-wait the remainder; Thread.sleep granularity is too coarse at 5k-10k/sec
                // target intervals (100-200 microseconds) to pace accurately.
                while (System.nanoTime() < nextDeadline) {
                    Thread.onSpinWait();
                }
            }
            nextDeadline += targetIntervalNanos;

            long start = System.nanoTime();
            RawPacketEnvelope envelope = RawPacketEnvelope.wrap(singlePacketFrame, "bench");
            List<RawQuotePacket> decoded = decoder.decode(envelope);
            RawQuotePacket packet = decoded.get(0);
            EnrichedNormalizedEvent event = mapper.mapToNormalizedEvent(packet, NIFTY_FUT, ingressTime);
            long elapsed = System.nanoTime() - start;
            latenciesNanos[i] = elapsed;

            if (event.tick() == null) {
                throw new IllegalStateException("benchmark wiring bug: normalization produced null tick");
            }
        }

        long[] sorted = Arrays.copyOf(latenciesNanos, latenciesNanos.length);
        Arrays.sort(sorted);
        double mean = Arrays.stream(sorted).average().orElse(0) / 1000.0;

        System.out.println(label + " (target=" + targetEventsPerSecond + " events/sec, n=" + totalEvents + "):");
        System.out.println("  mean   : " + String.format("%.2f", mean) + " us/event");
        System.out.println("  p50    : " + String.format("%.2f", percentile(sorted, 0.50)) + " us/event");
        System.out.println("  p95    : " + String.format("%.2f", percentile(sorted, 0.95)) + " us/event");
        System.out.println("  p99    : " + String.format("%.2f", percentile(sorted, 0.99)) + " us/event");
        System.out.println("  p99.9  : " + String.format("%.2f", percentile(sorted, 0.999)) + " us/event");
        System.out.println("  max    : " + String.format("%.2f", sorted[sorted.length - 1] / 1000.0) + " us/event");
    }

    public static void main(String[] args) {
        KiteBinaryPacketDecoder decoder = new KiteBinaryPacketDecoder();
        TickNormalizationMapper mapper = new DefaultTickNormalizationMapper(
                new SegmentPriceUnitConverter(),
                new VolumeAndOiNormalizer(),
                new ExchangeTimestampNormalizer(),
                new DepthNormalizationMapper(new SegmentPriceUnitConverter())
        );

        System.out.println("decode+normalize single-threaded latency/throughput benchmark");
        System.out.println("(JIT-warmed, System.nanoTime per-event timing, single producer thread -- matches the");
        System.out.println(" existing per-instrument single-worker processing model confirmed by");
        System.out.println(" IngestionWorkerBatchIsolationTest)");
        System.out.println();

        // Warm up the JIT before any measured run.
        for (int i = 0; i < 50_000; i++) {
            byte[] frame = frameOf(1);
            RawPacketEnvelope envelope = RawPacketEnvelope.wrap(frame, "warmup");
            List<RawQuotePacket> decoded = decoder.decode(envelope);
            mapper.mapToNormalizedEvent(decoded.get(0), NIFTY_FUT, Instant.now());
        }

        runAt("1,000 events/sec sustained", 1_000, 20_000, decoder, mapper);
        System.out.println();
        runAt("5,000 events/sec sustained", 5_000, 60_000, decoder, mapper);
        System.out.println();
        runAt("10,000 events/sec sustained", 10_000, 100_000, decoder, mapper);
        System.out.println();
        System.out.println("Unthrottled (max single-thread throughput, no pacing):");
        long start = System.nanoTime();
        int unthrottledCount = 200_000;
        byte[] frame = frameOf(1);
        for (int i = 0; i < unthrottledCount; i++) {
            RawPacketEnvelope envelope = RawPacketEnvelope.wrap(frame, "bench");
            List<RawQuotePacket> decoded = decoder.decode(envelope);
            mapper.mapToNormalizedEvent(decoded.get(0), NIFTY_FUT, Instant.now());
        }
        long elapsed = System.nanoTime() - start;
        double eventsPerSec = unthrottledCount / (elapsed / 1_000_000_000.0);
        System.out.println("  throughput: " + String.format("%.0f", eventsPerSec) + " events/sec (single thread, decode+normalize only)");
    }
}
