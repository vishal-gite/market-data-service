package com.marketdata.rustsidecar;

import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import com.marketdata.rustsidecar.protocol.SidecarMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Real end-to-end integration test: starts the ACTUAL compiled Rust sidecar binary
 * as a child process, performs a real TCP handshake, requests a real batch of
 * decode->normalize->validate->dedup->Kafka-publish work, and asserts on the real
 * counters reported back over the wire protocol.
 *
 * <p>Requires:
 * <ul>
 *   <li>The Rust sidecar binary built at {@code rust/target/release/rust-sidecar[.exe]}
 *       ({@code cargo build --workspace --release} from {@code rust/}).</li>
 *   <li>A reachable Kafka broker at {@code localhost:9092} (the project's
 *       {@code docker-compose.yml} {@code kafka} service) with the topic
 *       {@code marketdata.rust.sidecar.test} already created (auto-create is
 *       disabled on the broker).</li>
 * </ul>
 * Both preconditions are verified and the test is skipped (not failed) when either
 * is unavailable, consistent with the mandate's instruction never to fabricate a
 * passing result.</p>
 */
class RustSidecarLifecycleManagerIT {

    private static final String BINARY_PATH_BASE = "rust/target/release/rust-sidecar";
    private static final int TEST_PORT = 7879;
    private static final String TEST_TOPIC = "marketdata.rust.sidecar.test";

    private RustSidecarLifecycleManager manager;

    @AfterEach
    void tearDown() {
        if (manager != null) {
            manager.stop();
        }
    }

    private static String resolveBinary() {
        File plain = new File(BINARY_PATH_BASE);
        if (plain.isFile()) {
            return BINARY_PATH_BASE;
        }
        File withExe = new File(BINARY_PATH_BASE + ".exe");
        if (withExe.isFile()) {
            return BINARY_PATH_BASE + ".exe";
        }
        return null;
    }

    private static boolean kafkaReachable() {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("localhost", 9092), 1000);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    @Timeout(30)
    void realSidecarProcessHandshakesAndProcessesBatchThroughRealKafka() throws Exception {
        String binary = resolveBinary();
        Assumptions.assumeTrue(binary != null,
                "rust-sidecar binary not built; run `cargo build --workspace --release` in rust/ first");
        Assumptions.assumeTrue(kafkaReachable(),
                "Kafka broker not reachable on localhost:9092; run `docker compose up -d kafka` first");

        RustSidecarProperties properties = new RustSidecarProperties(
                true, binary, "127.0.0.1", TEST_PORT,
                "localhost:9092", TEST_TOPIC,
                Duration.ofSeconds(10), Duration.ofSeconds(10), 2,
                Duration.ofMillis(200), Duration.ofSeconds(5));
        manager = new RustSidecarLifecycleManager(properties, event -> { });
        manager.start();

        awaitState(RustSidecarLifecycleManager.State.HEALTHY, Duration.ofSeconds(10));

        // The sidecar no longer ships a hardcoded default instrument mapping
        // (mandate Section 9.5): the control plane must push it explicitly before
        // any batch can resolve a canonical instrument id.
        SidecarMessage.MappingSnapshotAck snapshotAck = manager.pushMappingSnapshot(1L, java.util.List.of(
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("kite", 256265, "NSE:NIFTY50-INDEX")));
        assertEquals(1L, snapshotAck.snapshotVersion());
        assertEquals(1, snapshotAck.acceptedEntries());

        SidecarMessage.BatchResult result = manager.requestSyntheticLoad(15);
        assertEquals(15, result.requested());
        assertEquals(15, result.published(), "all 15 synthetic events should be published to the real Kafka topic");
        assertEquals(0, result.publishErrors(), "no publish errors expected against a pre-created topic");
        assertEquals(null, result.kafkaConnectError());

        // Heartbeats should reflect real cumulative counters after the batch.
        awaitHeartbeatPublishedAtLeast(15, Duration.ofSeconds(10));

        manager.stop();
        assertEquals(RustSidecarLifecycleManager.State.STOPPED, manager.currentState());
    }

    @Test
    @Timeout(30)
    void mappingDeltaAppliesWhenVersionMatchesAndRejectsWithFallbackOnMismatch() throws Exception {
        String binary = resolveBinary();
        Assumptions.assumeTrue(binary != null,
                "rust-sidecar binary not built; run `cargo build --workspace --release` in rust/ first");
        Assumptions.assumeTrue(kafkaReachable(),
                "Kafka broker not reachable on localhost:9092; run `docker compose up -d kafka` first");

        RustSidecarProperties properties = new RustSidecarProperties(
                true, binary, "127.0.0.1", TEST_PORT + 2,
                "localhost:9092", TEST_TOPIC,
                Duration.ofSeconds(10), Duration.ofSeconds(10), 2,
                Duration.ofMillis(200), Duration.ofSeconds(5));
        manager = new RustSidecarLifecycleManager(properties, event -> { });
        manager.start();
        awaitState(RustSidecarLifecycleManager.State.HEALTHY, Duration.ofSeconds(10));

        SidecarMessage.MappingSnapshotAck snapshotAck = manager.pushMappingSnapshot(1L, java.util.List.of(
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("kite", 256265, "NSE:NIFTY50-INDEX")));
        assertEquals(1L, snapshotAck.snapshotVersion());

        // Correctly-based delta: baseVersion matches the sidecar's current version -> applied.
        SidecarMessage applied = manager.pushMappingDelta(1L, 2L, java.util.List.of(
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("dhan", 13, "NSE:NIFTY50-INDEX")));
        assertTrue(applied instanceof SidecarMessage.MappingDeltaAck, "delta with matching base version must be applied, got: " + applied);
        assertEquals(2L, ((SidecarMessage.MappingDeltaAck) applied).newVersion());

        // Stale-based delta: baseVersion no longer matches (sidecar is now at 2) -> rejected,
        // with the sidecar's real current version reported so the caller can fall back to a
        // full MappingSnapshot (mandate Section 4: "Failed synchronization retry").
        SidecarMessage rejected = manager.pushMappingDelta(1L, 3L, java.util.List.of(
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("angel_one", 99926000, "NSE:NIFTY50-INDEX")));
        assertTrue(rejected instanceof SidecarMessage.MappingDeltaRejected, "stale-base delta must be rejected, got: " + rejected);
        assertEquals(2L, ((SidecarMessage.MappingDeltaRejected) rejected).currentVersion());

        // Fallback: push a full snapshot built from the rejected response's current version onward.
        SidecarMessage.MappingSnapshotAck fallbackAck = manager.pushMappingSnapshot(3L, java.util.List.of(
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("kite", 256265, "NSE:NIFTY50-INDEX"),
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("dhan", 13, "NSE:NIFTY50-INDEX"),
                new com.marketdata.rustsidecar.protocol.ControlMessage.MappingEntry("angel_one", 99926000, "NSE:NIFTY50-INDEX")));
        assertEquals(3L, fallbackAck.snapshotVersion());
        assertEquals(3, fallbackAck.acceptedEntries());

        manager.stop();
    }

    @Test
    @Timeout(40)
    void supervisorDetectsRealCrashAndRestartsWithANewProcessAndPid() throws Exception {
        String binary = resolveBinary();
        Assumptions.assumeTrue(binary != null,
                "rust-sidecar binary not built; run `cargo build --workspace --release` in rust/ first");

        RustSidecarProperties properties = new RustSidecarProperties(
                true, binary, "127.0.0.1", TEST_PORT + 1,
                "localhost:9092", TEST_TOPIC,
                Duration.ofSeconds(10), Duration.ofSeconds(5), 5,
                Duration.ofMillis(200), Duration.ofSeconds(6));
        manager = new RustSidecarLifecycleManager(properties, event -> { });
        manager.start();
        awaitState(RustSidecarLifecycleManager.State.HEALTHY, Duration.ofSeconds(10));

        Process firstProcess = manager.currentProcessForTesting();
        long firstPid = firstProcess.pid();
        assertTrue(firstProcess.isAlive(), "sidecar process should be alive after successful handshake");

        // Simulate a real crash: forcibly kill the OS process out from under the
        // manager (not a graceful Shutdown message) - this is what an OOM-kill,
        // segfault, or `docker kill` on the sidecar container would look like.
        firstProcess.destroyForcibly();
        firstProcess.onExit().get(5, java.util.concurrent.TimeUnit.SECONDS);
        assertTrue(!firstProcess.isAlive(), "process should be confirmed dead after destroyForcibly");

        // The supervisor must detect the death (heartbeat timeout / dead process) and
        // bring up a genuinely new OS process with a different PID, re-handshaking.
        // We cannot simply poll currentState()==HEALTHY: that flag can still read as
        // stale HEALTHY (from before the crash was even detected) in the brief window
        // before the supervisor notices the dead connection, so we wait for both a
        // HEALTHY state AND a process handle with a genuinely different PID.
        awaitNewHealthyProcess(firstPid, Duration.ofSeconds(15));
        Process secondProcess = manager.currentProcessForTesting();
        assertTrue(secondProcess.isAlive(), "restarted sidecar process should be alive");
        assertTrue(secondProcess.pid() != firstPid,
                "restarted process must be a genuinely new OS process, not the same PID");

        manager.stop();
    }

    private void awaitNewHealthyProcess(long oldPid, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            Process candidate = manager.currentProcessForTesting();
            if (manager.currentState() == RustSidecarLifecycleManager.State.HEALTHY
                    && candidate != null && candidate.isAlive() && candidate.pid() != oldPid) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("timed out waiting for a new healthy sidecar process to replace pid " + oldPid
                + ", last state was " + manager.currentState());
    }

    private void awaitState(RustSidecarLifecycleManager.State expected, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (manager.currentState() == expected) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("timed out waiting for state " + expected + ", last state was " + manager.currentState());
    }

    private void awaitHeartbeatPublishedAtLeast(long minPublished, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            SidecarMessage.Heartbeat hb = manager.lastHeartbeat();
            if (hb != null && hb.published() >= minPublished) {
                return;
            }
            Thread.sleep(200);
        }
        assertTrue(false, "did not observe a heartbeat with published >= " + minPublished);
    }
}

