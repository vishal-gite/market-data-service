-- Batch 5.3: links a dataset_processing_jobs row (TIMEFRAME_DERIVATION, submitted on behalf of
-- a stale-partition reprocessing attempt) back to the stale_candle_partitions key + the
-- generation it was claimed at, so that when DerivationJobStatusPoller (p52-flink-orchestration)
-- observes the job reach a terminal state it can correctly call markReconciled (success, no newer
-- correction arrived mid-flight) or abandonReprocessing (failure, or a newer correction arrived
-- mid-flight and markReconciled's generation guard rejected it) on exactly the right partition.
--
-- One row per reprocessing attempt (not one row per partition): if a partition is reprocessed
-- more than once (e.g. abandoned and reclaimed after a newer correction), each attempt gets its
-- own row, keyed by the dataset_processing_jobs id that was submitted for it. This preserves a
-- full audit trail of every reprocessing attempt rather than only the most recent one.
--
-- Purely additive: no existing table/column is modified.
CREATE TABLE stale_partition_reprocessing_jobs (
    processing_job_id   UUID PRIMARY KEY REFERENCES dataset_processing_jobs (id),
    instrument_token    BIGINT NOT NULL CHECK (instrument_token > 0),
    trading_date        DATE NOT NULL,
    timeframe           VARCHAR(8) NOT NULL,
    claimed_generation  BIGINT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX stale_partition_reprocessing_jobs_partition_idx
    ON stale_partition_reprocessing_jobs (instrument_token, trading_date, timeframe);
