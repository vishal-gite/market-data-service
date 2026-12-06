package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Regression tests for finding G1: a Kafka-send failure for a historical archive event
 * must be durably persisted to disk (fsync'd) so {@link HistoricalArchiveSpoolReplayEngine}
 * can retry it later, rather than only being logged and lost.
 */
class HistoricalArchiveSpoolerTest {

    @TempDir
    Path tempDir;

    private final ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();

    @Test
    void spoolPersistsRecordDurablyToDisk() throws Exception {
        Path spoolDir = tempDir.resolve("archive-spool-ok");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);

        boolean result = spooler.spool(record());

        assertThat(result).isTrue();
        assertThat(spooler.totalSpooled()).isEqualTo(1);
        assertThat(spooler.totalSpoolFailures()).isEqualTo(0);
        try (var files = Files.list(spoolDir)) {
            assertThat(files.findFirst()).isPresent();
        }
    }

    @Test
    void spoolReturnsFalseAndNeverThrowsWhenDiskWriteFails() throws Exception {
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(tempDir.toString(), objectMapper);

        // Force the target spool file path to collide with a directory of the same name,
        // so the write fails with an IOException -- simulating a disk/permission failure
        // without relying on platform-specific ACL manipulation.
        Path targetFile = tempDir.resolve("historical-archive-" + todaySuffix() + ".spool");
        Files.deleteIfExists(targetFile);
        Files.createDirectories(targetFile);

        boolean result = spooler.spool(record());

        assertThat(result).isFalse();
        assertThat(spooler.totalSpoolFailures()).isEqualTo(1);

        Files.delete(targetFile);
    }

    // Part 1 residual remediation (item 7): write-ahead archival intent must be
    // acknowledgeable (removed) after a confirmed Kafka publish, so the replay engine
    // does not later re-publish an already-delivered record.
    @Test
    void spoolPendingThenAcknowledgeRemovesTheEntryFromDisk() throws Exception {
        Path spoolDir = tempDir.resolve("archive-spool-ack");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);
        HistoricalArchiveRecord record = record();

        assertThat(spooler.spoolPending(record)).isTrue();
        Path targetFile = spoolDir.resolve("historical-archive-" + todaySuffix() + ".spool");
        assertThat(Files.readAllLines(targetFile)).hasSize(1);

        spooler.acknowledge(record.recordId());

        assertThat(Files.exists(targetFile)).isFalse();
    }

    @Test
    void acknowledgeOnlyRemovesTheMatchingRecordLeavingOthersIntact() throws Exception {
        Path spoolDir = tempDir.resolve("archive-spool-ack-partial");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);
        HistoricalArchiveRecord first = record();
        HistoricalArchiveRecord second = record();

        spooler.spoolPending(first);
        spooler.spoolPending(second);

        spooler.acknowledge(first.recordId());

        Path targetFile = spoolDir.resolve("historical-archive-" + todaySuffix() + ".spool");
        List<String> remaining = Files.readAllLines(targetFile);
        assertThat(remaining).hasSize(1);
        assertThat(objectMapper.readValue(remaining.get(0), HistoricalArchiveRecord.class).recordId())
                .isEqualTo(second.recordId());
    }

    @Test
    void acknowledgeOfUnknownRecordIdIsABenignNoOp() {
        Path spoolDir = tempDir.resolve("archive-spool-ack-unknown");
        HistoricalArchiveSpooler spooler = new HistoricalArchiveSpooler(spoolDir.toString(), objectMapper);
        spooler.spoolPending(record());

        assertThatCode(() -> spooler.acknowledge(UUID.randomUUID())).doesNotThrowAnyException();
    }

    private static String todaySuffix() {
        return java.time.LocalDate.now().format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE);
    }

    private HistoricalArchiveRecord record() {
        Instant now = Instant.now();
        return new HistoricalArchiveRecord(
                HistoricalArchiveRecord.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID(),
                UUID.randomUUID().toString(),
                "KITE",
                738561L,
                "NSE",
                "EQ",
                "RELIANCE",
                "MINUTE",
                now.minusSeconds(60),
                now,
                new BigDecimal("2500.00"),
                new BigDecimal("2550.00"),
                new BigDecimal("2490.00"),
                new BigDecimal("2510.00"),
                1000L,
                null,
                UUID.randomUUID(),
                UUID.randomUUID(),
                now,
                HistoricalArchiveRecord.SOURCE_SYSTEM_HISTORICAL_BACKFILL,
                0
        );
    }
}
