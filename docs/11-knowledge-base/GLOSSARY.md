# Glossary

| Term | Meaning |
|---|---|
| **Canonical instrument** | The platform-wide, provider-independent identity for a tradable instrument (e.g. a specific NSE equity or F&O contract), resolved via point-in-time provider→canonical mappings so the same contract is recognized consistently regardless of which broker supplied the tick. |
| **Provider / broker** | An external market-data source: Kite Connect (Zerodha), DhanHQ, or Angel One (SmartAPI). |
| **Live broker** | The single, currently-active broker for real-time ingestion (`LiveMarketDataProvider`) — not a runtime-switchable multi-broker pool. |
| **Candle / OHLCV** | An aggregated Open/High/Low/Close/Volume (and Open Interest, for derivatives) bar over a fixed time bucket (e.g. 1m, 5m, 1d). |
| **Timeframe derivation** | Computing higher-timeframe candles (3m/5m/10m/15m/30m/1h/1d) from the base 1-minute candles. |
| **Session-aware bucketing** | Bucketing candles anchored at the trading session's open time, not at epoch/midnight — avoids misaligned bucket boundaries. |
| **Correction** | A revision to a previously-published candle (e.g. due to a late tick or broker-side data revision). |
| **Authoritative candle selection** | The deterministic algorithm that picks the single correct candle version when multiple (possibly conflicting) versions exist, using sequence numbers and explicit ambiguity detection. |
| **Outbox pattern** | Writing an event-to-be-published in the same database transaction as the business change, then publishing it asynchronously with retry — guarantees the event is never silently lost even if the in-process publish attempt fails. |
| **Stale partition** | A unit of archived data (instrument + trading date + timeframe) known to be out of date because a correction arrived after it was archived; tracked until reprocessed. |
| **Generation** | A monotonically increasing counter on a stale partition, used to prevent an older reprocessing attempt from incorrectly marking a partition "reconciled" after a newer correction has already arrived. |
| **Iceberg** | Apache Iceberg — the open table format used for the historical data lake (ACID snapshots, schema/partition evolution). |
| **RowDelta** | An Iceberg API for atomically adding/removing rows in a single commit — used here for atomic candle replacement during corrections. |
| **Snapshot** | An immutable, queryable point-in-time version of an Iceberg table. **Snapshot IDs must not be assumed to be chronological sequence numbers.** |
| **Garage** | The S3-compatible object storage backing the Iceberg table's data/metadata files (via `S3FileIO`). |
| **Bounded job** | A Flink job that processes a fixed, finite input (e.g. one trading date's archived ticks) and terminates — as opposed to a continuously-running streaming job. |
| **Research dataset** | A versioned, multi-instrument slice of historical OHLCV/OI data assembled by S1 for downstream (S2/S3) consumption — **not** an ML feature/label dataset (that is S3's "dataset" concept). |
| **Dataset revision** | An immutable version of a research dataset's content, identified by a deterministic content hash; a "no-op refresh" occurs when recomputation yields an identical hash, so no new revision is published. |
| **Lineage** | The traceable chain from a dataset revision to its constituent source jobs, Iceberg snapshots, and correction history. |
| **Bounded Iceberg query** | A snapshot-pinned, row/date-range-limited read from the Iceberg table, used by the historical query API and export job — guarantees a given dataset revision always returns the same data, never silently substituted latest-HEAD data. |
| **Presigned URL** | A time-limited, cryptographically signed URL granting temporary access to a specific object in Garage without broader credentials. |
