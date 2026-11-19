package com.marketdata.connectivity.rust;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for finding A1: durable spool/replay recovery for raw,
 * provider-originated frames that have no Java-side decoder (Dhan/Angel One) and
 * therefore cannot simply fall back to Java decoding the way Kite frames can.
 */
class RawFrameDiskSpoolerTest {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void spoolFrameDurablyPersistsAndIsQueryable() {
        RawFrameDiskSpooler spooler = new RawFrameDiskSpooler(tempDir.resolve("spool-ok").toString(), objectMapper);

        spooler.spoolFrame("dhan", "conn-1", "hello".getBytes(StandardCharsets.UTF_8), "sidecar-unavailable");

        assertThat(spooler.lastWriteFailed()).isFalse();
        assertThat(spooler.totalSpooled()).isEqualTo(1);
        assertThat(spooler.pendingCount()).isEqualTo(1);
    }

    @Test
    void spoolWriteFailurePropagatesAndIsQueryable() throws Exception {
        Path spoolDir = tempDir.resolve("spool-fail");
        RawFrameDiskSpooler spooler = new RawFrameDiskSpooler(spoolDir.toString(), objectMapper);

        // Force the target file path to collide with a directory of the same name so the
        // underlying FileOutputStream fails, simulating a disk/permission failure.
        Path targetFile = spoolDir.resolve("raw-frames-" + todaySuffix() + ".spool");
        Files.deleteIfExists(targetFile);
        Files.createDirectories(targetFile);

        assertThatThrownBy(() -> spooler.spoolFrame("angelone", "conn-2", new byte[]{1, 2, 3}, "queue-full"))
                .isInstanceOf(RawFrameSpoolException.class);

        assertThat(spooler.lastWriteFailed()).isTrue();
        assertThat(spooler.totalSpoolFailures()).isEqualTo(1);

        Files.delete(targetFile);
    }

    @Test
    void replayPendingInvokesCallbackAndRemovesSuccessfullyReplayedRecords() {
        RawFrameDiskSpooler spooler = new RawFrameDiskSpooler(tempDir.resolve("spool-replay").toString(), objectMapper);
        spooler.spoolFrame("dhan", "conn-1", "frame-a".getBytes(StandardCharsets.UTF_8), "sidecar-unavailable");
        spooler.spoolFrame("dhan", "conn-1", "frame-b".getBytes(StandardCharsets.UTF_8), "sidecar-unavailable");

        List<String> replayedPayloads = new ArrayList<>();
        int replayed = spooler.replayPending((provider, connectionId, rawFrame) -> {
            replayedPayloads.add(new String(rawFrame, StandardCharsets.UTF_8));
            return true;
        });

        assertThat(replayed).isEqualTo(2);
        assertThat(replayedPayloads).containsExactlyInAnyOrder("frame-a", "frame-b");
        assertThat(spooler.pendingCount()).isEqualTo(0);
        assertThat(spooler.totalReplayed()).isEqualTo(2);
    }

    @Test
    void replayPendingLeavesFailedRecordsSpooledForNextAttempt() {
        RawFrameDiskSpooler spooler = new RawFrameDiskSpooler(tempDir.resolve("spool-partial-replay").toString(), objectMapper);
        spooler.spoolFrame("dhan", "conn-1", "frame-a".getBytes(StandardCharsets.UTF_8), "sidecar-unavailable");

        int replayed = spooler.replayPending((provider, connectionId, rawFrame) -> false);

        assertThat(replayed).isEqualTo(0);
        assertThat(spooler.pendingCount()).isEqualTo(1);

        // A subsequent attempt that succeeds must still find the record.
        AtomicInteger calls = new AtomicInteger();
        int secondAttempt = spooler.replayPending((provider, connectionId, rawFrame) -> {
            calls.incrementAndGet();
            return true;
        });

        assertThat(secondAttempt).isEqualTo(1);
        assertThat(calls.get()).isEqualTo(1);
        assertThat(spooler.pendingCount()).isEqualTo(0);
    }

    @Test
    void replayPendingQuarantinesCorruptRecordsWithoutBlockingOtherRecords() throws Exception {
        Path spoolDir = tempDir.resolve("spool-corrupt");
        Files.createDirectories(spoolDir);
        Path spoolFile = spoolDir.resolve("raw-frames-" + todaySuffix() + ".spool");
        RawFrameDiskSpooler spooler = new RawFrameDiskSpooler(spoolDir.toString(), objectMapper);
        spooler.spoolFrame("dhan", "conn-1", "frame-good".getBytes(StandardCharsets.UTF_8), "sidecar-unavailable");
        // Inject a corrupt line directly into the spool file alongside the valid one.
        Files.writeString(spoolFile, "{ not valid json" + System.lineSeparator(),
                StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.APPEND);

        List<String> replayedPayloads = new ArrayList<>();
        int replayed = spooler.replayPending((provider, connectionId, rawFrame) -> {
            replayedPayloads.add(new String(rawFrame, StandardCharsets.UTF_8));
            return true;
        });

        assertThat(replayed).isEqualTo(1);
        assertThat(replayedPayloads).containsExactly("frame-good");
        assertThat(spooler.totalQuarantinedCorrupt()).isEqualTo(1);
        assertThat(spooler.pendingCount()).isEqualTo(0);
    }

    private static String todaySuffix() {
        return java.time.LocalDate.now().format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE);
    }
}
