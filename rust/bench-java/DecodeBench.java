import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

/**
 * Minimal std-only (no JMH) throughput measurement for the existing, already-tested
 * Java KiteBinaryPacketDecoder, built to be directly comparable to the Rust
 * decode_bench harness: identical FULL-packet fixture, identical frame size (100
 * packets/frame), identical total packet count (2,000,000), single-threaded,
 * System.nanoTime() wall-clock timing. Not a statistically rigorous JMH benchmark -
 * numbers are directional only, exactly as the Rust bench is labeled.
 */
public final class DecodeBench {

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
        buf.putInt(1_766_999_900);
        buf.putInt(900);
        buf.putInt(1000);
        buf.putInt(800);
        buf.putInt(1_767_000_000);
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
            packets[i] = fullPacket(1000 + i);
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

    public static void main(String[] args) {
        final int packetsPerFrame = 100;
        final int frames = 20_000; // 2,000,000 decoded packets total, matching the Rust bench

        byte[] frame = frameOf(packetsPerFrame);
        KiteBinaryPacketDecoder decoder = new KiteBinaryPacketDecoder();

        // Warm up the JIT before timing, since the Rust binary is natively compiled
        // ahead-of-time and has no warm-up phase; an un-warmed JVM comparison would
        // not be a fair/honest comparison.
        long warmupDecoded = 0;
        for (int i = 0; i < 5_000; i++) {
            RawPacketEnvelope envelope = RawPacketEnvelope.wrap(frame, "bench");
            List<RawQuotePacket> decoded = decoder.decode(envelope);
            warmupDecoded += decoded.size();
        }

        long decodedCount = 0;
        long start = System.nanoTime();
        for (int i = 0; i < frames; i++) {
            RawPacketEnvelope envelope = RawPacketEnvelope.wrap(frame, "bench");
            List<RawQuotePacket> decoded = decoder.decode(envelope);
            decodedCount += decoded.size();
        }
        long elapsedNanos = System.nanoTime() - start;

        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        double eventsPerSec = decodedCount / elapsedSeconds;
        double nsPerPacket = (double) elapsedNanos / decodedCount;

        System.out.println("kite decoder throughput benchmark (JIT-warmed, System.nanoTime only, single-threaded)");
        System.out.println("  warmup iterations      : 5000 frames (" + warmupDecoded + " packets, discarded)");
        System.out.println("  frames decoded          : " + frames);
        System.out.println("  packets per frame       : " + packetsPerFrame);
        System.out.println("  total packets decoded   : " + decodedCount);
        System.out.println("  wall time               : " + String.format("%.3f", elapsedSeconds) + " s");
        System.out.println("  throughput              : " + String.format("%.0f", eventsPerSec) + " packets/sec");
        System.out.println("  mean latency/packet     : " + String.format("%.1f", nsPerPacket) + " ns");
    }
}
