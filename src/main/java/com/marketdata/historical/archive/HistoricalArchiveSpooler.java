package com.marketdata.historical.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.SyncFailedException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Durable-on-disk fallback for {@link HistoricalArchiveRecord} events that could not be
 * published to the Kafka historical/archive topic (finding G1).
 *
 * <p>Modeled directly on the proven {@code FallbackDiskSpooler} pattern (same
 * JSONL-append + explicit {@code fsync} durability guarantee) rather than introducing a
 * new mechanism: each append is fsync'd before returning so a successful spool is a
 * genuine durability guarantee, not a buffered write that could be lost on a crash.</p>
 *
 * <p>Unlike {@code FallbackDiskSpooler}, {@link #spool(HistoricalArchiveRecord)} never
 * throws: {@link HistoricalArchiveEventPublisher} must never let a data-lake archival
 * problem propagate into the backfill chunk loop (Phase 7 mandate section 1), so a
 * spool failure here is itself just another "never block, never fail the backfill"
 * failure mode -- it is logged at CRITICAL and exposed via health counters so an
 * operator can alert on it, but the candle itself always remains durable in
 * TimescaleDB regardless of whether this spool attempt succeeds.</p>
 */
@Component
public class HistoricalArchiveSpooler {

    private static final Logger log = LoggerFactory.getLogger(HistoricalArchiveSpooler.class);

    private final Path spoolDirectory;
    private final ObjectMapper objectMapper;
    private final AtomicLong totalSpooled = new AtomicLong(0);
    private final AtomicLong totalSpoolFailures = new AtomicLong(0);

    public HistoricalArchiveSpooler(
            @Value("${marketdata.historical.archive.fallback-spool-dir:./var/spool/historical-archive}") String spoolDir,
            ObjectMapper objectMapper
    ) {
        this.spoolDirectory = Paths.get(spoolDir);
        this.objectMapper = objectMapper;
        try {
            Files.createDirectories(this.spoolDirectory);
        } catch (IOException e) {
            log.error("Failed to create historical archive fallback spool directory: {}", this.spoolDirectory, e);
        }
    }

    /**
     * Durably appends {@code record} to today's archive fallback spool file so
     * {@link HistoricalArchiveSpoolReplayEngine} can retry publishing it later.
     *
     * @return {@code true} if the record was durably persisted to disk; {@code false}
     *         if even the fallback spool failed (the candle remains the durable record
     *         of truth in TimescaleDB either way -- this method never throws).
     */
    public synchronized boolean spool(HistoricalArchiveRecord record) {
        return appendToSpoolFile(record);
    }

    /**
     * Write-ahead durability (Part 1 residual remediation item 7): durably appends
     * {@code record} to today's spool file BEFORE the caller attempts a Kafka publish,
     * establishing recoverable archival intent that survives a crash occurring anywhere
     * between a committed candle and a successful Kafka acknowledgement -- including a
     * crash before {@link HistoricalArchiveEventPublisher}'s failure callback could ever
     * run. Semantically identical append to {@link #spool(HistoricalArchiveRecord)};
     * named separately only to make call-site intent self-documenting. The caller must
     * follow a successful publish with {@link #acknowledge(java.util.UUID)} to remove the
     * now-redundant entry; until acknowledged, {@link HistoricalArchiveSpoolReplayEngine}
     * will durably retry it, same as any other spooled record.
     */
    public synchronized boolean spoolPending(HistoricalArchiveRecord record) {
        return appendToSpoolFile(record);
    }

    private boolean appendToSpoolFile(HistoricalArchiveRecord record) {
        String dateSuffix = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        Path targetFile = spoolDirectory.resolve("historical-archive-" + dateSuffix + ".spool");

        String json;
        try {
            json = objectMapper.writeValueAsString(record) + System.lineSeparator();
        } catch (Exception e) {
            totalSpoolFailures.incrementAndGet();
            log.error("CRITICAL: failed to serialize historical archive record {} for fallback spool; "
                    + "data-lake archival for this candle will be permanently missing (TimescaleDB remains "
                    + "the durable source of record)", record.recordId(), e);
            return false;
        }

        try (FileOutputStream fos = new FileOutputStream(targetFile.toFile(), true)) {
            fos.write(json.getBytes(StandardCharsets.UTF_8));
            fos.flush();
            fos.getFD().sync();
        } catch (SyncFailedException syncFailure) {
            totalSpoolFailures.incrementAndGet();
            log.error("CRITICAL: failed to fsync historical archive fallback spool file {}", targetFile, syncFailure);
            return false;
        } catch (IOException e) {
            totalSpoolFailures.incrementAndGet();
            log.error("CRITICAL: failed to append historical archive record {} to fallback spool file {}",
                    record.recordId(), targetFile, e);
            return false;
        }

        totalSpooled.incrementAndGet();
        return true;
    }

    /**
     * Removes the write-ahead spool entry for {@code recordId}, called after a successful
     * Kafka acknowledgement so {@link HistoricalArchiveSpoolReplayEngine} does not later
     * re-publish an already-delivered record. Checks today's and yesterday's spool files
     * (bounded, not an unbounded directory scan) since {@link #spoolPending} always targets
     * "today" at write time and acknowledgement normally follows within milliseconds to a
     * few seconds -- the only realistic window in which the two calls could straddle a
     * midnight file-rollover boundary. A record not found in either file is a benign no-op:
     * it may already have been replayed and deleted by {@link HistoricalArchiveSpoolReplayEngine},
     * which is a harmless, expected race (the replay engine always re-publishes before
     * deleting, so the Kafka message was never lost -- only possibly duplicated, which
     * downstream consumers of this at-least-once topic already tolerate).
     */
    public synchronized void acknowledge(UUID recordId) {
        String today = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        String yesterday = LocalDate.now().minusDays(1).format(DateTimeFormatter.BASIC_ISO_DATE);
        removeRecordFromFile(spoolDirectory.resolve("historical-archive-" + today + ".spool"), recordId);
        removeRecordFromFile(spoolDirectory.resolve("historical-archive-" + yesterday + ".spool"), recordId);
    }

    private void removeRecordFromFile(Path file, UUID recordId) {
        if (!Files.exists(file)) {
            return;
        }
        List<String> lines;
        try {
            lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.warn("Failed to read historical archive spool file {} while acknowledging record {}; "
                    + "leaving it untouched (record may be harmlessly re-replayed later)", file, recordId, e);
            return;
        }

        List<String> remaining = new ArrayList<>(lines.size());
        boolean removed = false;
        for (String line : lines) {
            if (line.isBlank()) {
                continue;
            }
            if (!removed && matchesRecordId(line, recordId)) {
                removed = true;
                continue;
            }
            remaining.add(line);
        }
        if (!removed) {
            return;
        }

        try {
            if (remaining.isEmpty()) {
                Files.deleteIfExists(file);
            } else {
                Path tempFile = file.resolveSibling(file.getFileName().toString() + ".tmp");
                Files.write(tempFile, remaining, StandardCharsets.UTF_8);
                Files.move(tempFile, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            log.warn("Acknowledged historical archive record {} but failed to rewrite spool file {}; "
                    + "it may be harmlessly re-replayed and re-acknowledged later", recordId, file, e);
        }
    }

    private boolean matchesRecordId(String line, UUID recordId) {
        try {
            HistoricalArchiveRecord record = objectMapper.readValue(line, HistoricalArchiveRecord.class);
            return recordId.equals(record.recordId());
        } catch (Exception e) {
            return false;
        }
    }

    public long totalSpooled() {
        return totalSpooled.get();
    }

    public long totalSpoolFailures() {
        return totalSpoolFailures.get();
    }

    Path spoolDirectory() {
        return spoolDirectory;
    }
}
