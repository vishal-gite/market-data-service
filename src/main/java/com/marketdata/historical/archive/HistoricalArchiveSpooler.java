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
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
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
