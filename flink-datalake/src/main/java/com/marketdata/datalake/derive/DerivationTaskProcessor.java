package com.marketdata.datalake.derive;

import com.marketdata.datalake.iceberg.IcebergRowDeltaWriter;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Executes one {@link DerivationTaskSpec} end to end against a bootstrapped Iceberg
 * {@link Table}: bounded scan of the task's authoritative 1-minute rows (scoped to
 * {@code canonicalInstrumentId} + {@code candle_interval='1m'}, narrowed in-memory to
 * the task's session window -- same Expression-narrowing-then-in-memory-exactness
 * pattern {@code IcebergRowDeltaWriter} already uses, since {@code bucket_start_time}
 * cannot be expressed as an Iceberg literal from the generic {@code Record} API),
 * rem-4.3 authoritative selection over that scan (reusing {@link
 * IcebergRowDeltaWriter#selectAuthoritativeCandidates}, not a separate implementation),
 * derivation via {@link SessionAwareTimeframeDerivationEngine} for every requested
 * target timeframe, and a single atomic publish via {@link
 * IcebergRowDeltaWriter#replace(Table, List, String)} keyed on the task's deterministic
 * {@link DerivationTaskSpec#operationId()} (idempotent re-run / crash-recovery safe --
 * reuses rem-4.4's durable-operation-identity machinery rather than inventing a new one).
 *
 * <p>Kept free of any Flink API so it is directly unit-testable (and reusable from a
 * plain-Java/CLI recovery tool) without needing a Flink execution environment; {@code
 * DatasetDerivationJob} wraps this in a thin {@code RichMapFunction} for distributed,
 * parallel execution across the Flink cluster, one task per (instrument, date) pair.</p>
 */
public final class DerivationTaskProcessor {

    private static final Logger log = LoggerFactory.getLogger(DerivationTaskProcessor.class);

    private final SessionAwareTimeframeDerivationEngine engine = new SessionAwareTimeframeDerivationEngine();

    public DerivationTaskResult process(Table table, DerivationTaskSpec task, Long pinnedSnapshotId) {
        try {
            if (IcebergRowDeltaWriter.isOperationAlreadyCommitted(table, task.operationId())) {
                log.info("DerivationTaskProcessor: task {} already committed (operationId={}); skipping re-derivation.",
                        task, task.operationId());
                return DerivationTaskResult.success(task.getCanonicalInstrumentId(), task.getTradingDate(),
                        task.operationId(), 0, 0, 0, true);
            }

            List<Record> scanned = scanOneMinuteCandles(table, task, pinnedSnapshotId);
            List<Record> authoritative = scanned.isEmpty()
                    ? List.of()
                    : IcebergRowDeltaWriter.selectAuthoritativeCandidates(scanned);
            List<com.marketdata.datalake.model.ArchiveCandleRecord> authoritativeCandles = new ArrayList<>();
            for (Record row : authoritative) {
                authoritativeCandles.add(IcebergArchiveRecordConverter.toArchiveCandleRecord(row));
            }

            List<Record> outputRows = new ArrayList<>();
            int totalPartial = 0;
            int totalMissing = 0;
            for (String code : task.getTargetTimeFrameCodes()) {
                TimeFrame timeFrame = TimeFrame.fromCode(code);
                DerivationResult result = engine.derive(
                        authoritativeCandles, timeFrame, task.getSessionStart(), task.getSessionEnd());
                totalPartial += result.partialCount();
                totalMissing += result.missingBucketCount();
                String chunkId = IcebergArchiveRecordConverter.deterministicChunkId(
                        task.getCanonicalInstrumentId(), task.getTradingDate(), code);
                for (DerivedCandle candle : result.candles()) {
                    outputRows.add(IcebergArchiveRecordConverter.toIcebergRecord(
                            table.schema(), candle, task.operationId(), chunkId));
                }
            }

            if (outputRows.isEmpty()) {
                log.info("DerivationTaskProcessor: task {} produced zero candles (no authoritative 1m input in "
                        + "session window); nothing to publish.", task);
                return DerivationTaskResult.success(task.getCanonicalInstrumentId(), task.getTradingDate(),
                        task.operationId(), 0, totalPartial, totalMissing, false);
            }

            IcebergRowDeltaWriter.replace(table, outputRows, task.operationId());

            return DerivationTaskResult.success(task.getCanonicalInstrumentId(), task.getTradingDate(),
                    task.operationId(), outputRows.size(), totalPartial, totalMissing, false);
        } catch (RuntimeException e) {
            log.error("DerivationTaskProcessor: task {} failed", task, e);
            return DerivationTaskResult.failure(task.getCanonicalInstrumentId(), task.getTradingDate(),
                    task.operationId(), e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    /** Convenience overload: no pinned snapshot (reads the table's current snapshot). */
    public DerivationTaskResult process(Table table, DerivationTaskSpec task) {
        return process(table, task, null);
    }

    private List<Record> scanOneMinuteCandles(Table table, DerivationTaskSpec task, Long pinnedSnapshotId) {
        org.apache.iceberg.expressions.Expression filter = Expressions.and(
                Expressions.equal("canonical_instrument_id", task.getCanonicalInstrumentId()),
                Expressions.equal("candle_interval", "1m"));

        IcebergGenerics.ScanBuilder scanBuilder = IcebergGenerics.read(table).where(filter);
        if (pinnedSnapshotId != null) {
            scanBuilder = scanBuilder.useSnapshot(pinnedSnapshotId);
        }

        List<Record> results = new ArrayList<>();
        try (CloseableIterable<Record> scanned = scanBuilder.build()) {
            for (Record row : scanned) {
                java.time.OffsetDateTime bucketStart = (java.time.OffsetDateTime) row.getField("bucket_start_time");
                java.time.Instant instant = bucketStart.toInstant();
                if (!instant.isBefore(task.getSessionStart()) && instant.isBefore(task.getSessionEnd())) {
                    if (task.getProvider() == null || task.getProvider().equals(row.getField("provider"))) {
                        results.add(row);
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to scan 1-minute candles for " + task, e);
        }
        return results;
    }
}
