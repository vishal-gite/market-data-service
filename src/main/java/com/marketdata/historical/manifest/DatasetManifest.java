package com.marketdata.historical.manifest;

import com.marketdata.calendar.model.MarketSegment;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.repository.ArchivePublicationCounts;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * MVP implementation of the dataset manifest proposed in
 * {@code docs/HISTORICAL_S2_S3_DATASET_CONTRACT.md} §1 (Capability I / Phase 3 Task 4.3).
 *
 * <p><b>Scope note:</b> this record intentionally implements only the subset of the full
 * proposed schema that is derivable today from verified, already-persisted data
 * ({@code historical_backfill_jobs}/{@code historical_chunk_executions} via
 * {@code BackfillJobProgress}/{@code BackfillAuditRecord}, the canonical instrument
 * mapping layer, and — as of Batch 4.3 — the {@code historical_coverage_ledger}
 * reconciled in Batch 4.2). The following Phase-1-proposed fields remain deliberately
 * omitted rather than fabricated, because no verified backing data source exists for them
 * yet: {@code icebergSnapshotId} (no Iceberg snapshot-id correlation exists), {@code
 * instrumentMasterVersion} (the Batch 4.1 snapshot archive has no explicit version/sequence
 * concept yet, only a snapshot date), {@code tradingSessionsCovered} (would duplicate {@code
 * missingDataSummary}'s date range without new information), and {@code retryLineage} (no
 * multi-version/reprocessing tracking exists yet — every manifest here is {@code
 * datasetVersion = 1}; version increment requires persisting manifests, which this batch does
 * not introduce). Extending this record further is explicit future-phase work once those
 * upstream data sources exist (see {@code docs/service-1-audit/FUTURE_CAPABILITY_RECOMMENDATIONS.md}
 * Capability H/I).
 *
 * <p><b>Batch 4.3 additions:</b> {@code schemaVersion} (a static constant identifying this
 * manifest shape, so consumers can detect future schema changes) and {@code missingDataSummary}
 * (the actual reconciled coverage gaps for this dataset's instrument/timeframe/date-range,
 * sourced from {@code historical_coverage_ledger} — empty, never fabricated, when no gaps are
 * recorded or the ledger is unavailable).
 *
 * <p><b>Phase 4.3 correctness fix:</b> {@code missingDataEvaluationStatus} was added (bumping
 * {@code CURRENT_SCHEMA_VERSION} to 2) because an empty {@code missingDataSummary} is
 * ambiguous on its own — it previously meant both "coverage was checked, no gaps found" and
 * "coverage could not be checked" identically. Consumers MUST check
 * {@code missingDataEvaluationStatus == EVALUATED} before treating an empty
 * {@code missingDataSummary} as "no missing data"; see {@link MissingDataEvaluationStatus}.
 *
 * <p><b>Task 1.6 addition:</b> {@code archivePublicationCounts} was added (bumping {@code
 * CURRENT_SCHEMA_VERSION} to 3) to separate "ingestion completion" (TimescaleDB chunk
 * persistence, i.e. {@code completenessStatus}) from "dataset readiness" (whether persisted
 * candles are actually known to have reached the Kafka archive topic that feeds the data-lake
 * pipeline). {@code null} means archive-publication tracking is unavailable in this deployment
 * (the collaborator was not wired) — never fabricated as all-zero. This reflects Kafka-publish
 * confirmation only; it does not confirm the corresponding Iceberg table commit (see {@code
 * KNOWN_ISSUES.md} KI-41 for that explicitly scoped-out capability). See
 * {@link DatasetManifestEventFactory} for how this field gates {@code DATASET_READY}.
 *
 * <p><b>Part 1 residual remediation (item 3 / KI-41 closed):</b> {@code icebergArchiveCommitStatus}
 * was added (bumping {@code CURRENT_SCHEMA_VERSION} to 4) to close the gap the preceding
 * paragraph explicitly flagged as scoped out: Kafka archive-topic delivery is no longer treated
 * as proof that the data-lake Iceberg table actually committed this job's rows. See {@link
 * IcebergArchiveCommitStatus} and {@link DatasetManifestEventFactory#eventsFor} for how this
 * additionally gates {@code DATASET_READY}.
 */
public record DatasetManifest(
        String datasetId,
        int datasetVersion,
        int schemaVersion,
        UUID jobId,
        long instrumentToken,
        String tradingSymbol,
        boolean isDerivative,
        MarketSegment exchangeSegment,
        String provider,
        UUID canonicalInstrumentId,
        HistoricalInterval timeframe,
        Instant fromTimestamp,
        Instant toTimestamp,
        int chunksSucceeded,
        int chunksFailed,
        int chunksPending,
        long recordCount,
        DatasetCompletenessStatus completenessStatus,
        MissingDataEvaluationStatus missingDataEvaluationStatus,
        List<DatasetManifestGap> missingDataSummary,
        Instant jobCreatedAt,
        Instant generatedAt,
        ArchivePublicationCounts archivePublicationCounts,
        IcebergArchiveCommitStatus icebergArchiveCommitStatus
) {
    /** Current shape of this manifest; bump whenever a field is added/removed/retyped. */
    public static final int CURRENT_SCHEMA_VERSION = 4;

    /** Deterministic, stable dataset identity for one (instrument, timeframe, date-range) combination. */
    public static String datasetIdFor(long instrumentToken, HistoricalInterval timeframe, Instant from, Instant to) {
        return instrumentToken + ":" + timeframe.name() + ":" + from + ":" + to;
    }
}
