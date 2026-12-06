# Service 1 — Master Correction & Completion Mandate: Verified Status (latest)

Honest, evidence-based status against the **Master Correction & Completion
Mandate** (the follow-up remediation pass covering ingestion data-loss risk,
per-instrument ordering, Rust canonical-event/dedup/validation correctness,
and Java-Rust IPC). This section supersedes nothing below it (Phases 1-10 are
an earlier status pass against a different, broader mandate) — it documents
what changed in this remediation pass specifically. Classifications:
IMPLEMENTED AND VERIFIED / IMPLEMENTED BUT NOT FULLY VERIFIED / PARTIALLY
IMPLEMENTED / NOT IMPLEMENTED / BLOCKED / DEFERRED (with justification).

## Section 3 — Java ingestion data-loss risks

**3.1 `BoundedDisruptorBuffer` misnaming — IMPLEMENTED AND VERIFIED.**
Renamed to `BoundedQueueIngestionBuffer.java` (old file deleted). Decision:
**RETAIN the `ArrayBlockingQueue`-based design, rename only** (Option A from
the mandate) — no measured bottleneck justified the complexity/dependency cost
of a real LMAX Disruptor ring buffer; the mandate explicitly forbids choosing
Disruptor "because the name sounds faster." Documented in the file's doc
comment. Verified: `mvnw -o compile` clean, full Java suite green.

**3.2 Queue-full behavior / metric classification — IMPLEMENTED AND
VERIFIED.** `IngestionMetricsRecorder` gained three new, previously-conflated
counters: `recordQueueOverflowRejection()` (ring-buffer-full, a capacity
signal, not corruption), `recordEnvelopeProcessingFailure(reason)` (decode or
route failure, with a reason string distinguishing decode-stage from
lane/route-stage), and `recordLaneSaturationRejection(token)` (per-instrument
lane overload). `BoundedQueueIngestionBuffer` now calls
`recordQueueOverflowRejection()` instead of the old generic
`RING_BUFFER_DROPPED` conflation. Bounded `offer()` with timeout is used
throughout — no unbounded queue, no indefinite WebSocket-callback blocking, no
silent discard.

**3.3 `IngestionWorker` batch exception isolation — IMPLEMENTED AND
VERIFIED.** Rewritten as a single FIFO dispatcher with a per-envelope
try/catch in `processEnvelope()`: one bad envelope is caught, logged, and
recorded via `recordEnvelopeProcessingFailure`, and does **not** abort
processing of the remaining drained batch. New test file
`IngestionWorkerBatchIsolationTest.java` (7 tests) covers first/middle/last/
multiple-failure scenarios, decode-failure isolation, and route/adapter
(simulated Kafka-send) failure isolation, each asserting exact event counts via
a combined terminal-outcome latch. Verified:
`mvnw -o test -Dtest=IngestionWorkerBatchIsolationTest` green (7/7), full suite
green (zero regressions).

**3.4 Coordinated shutdown — PARTIALLY IMPLEMENTED.** `IngestionPipeline`
stops the dispatcher, awaits its termination, then stops/drains the
`InstrumentPartitionRouter` with a deadline (steps 1-4 and 9 of the mandate's
10-step sequence are implemented and covered by a graceful-shutdown test in
`IngestionWorkerBatchIsolationTest`). **NOT implemented**: explicit
step-by-step verification of Kafka-publisher flush / persistence-writer flush
/ recovery-checkpoint-persist as a *single coordinated* shutdown sequence
across those specific components (they have their own independent shutdown
hooks from earlier work, not newly unified here). Documented as a remaining
gap rather than claimed complete.

## Section 4 — Per-instrument ordering and concurrency

**IMPLEMENTED AND VERIFIED.** New package `com.marketdata.ingestion.routing`:
`InstrumentLane` (single-consumer FIFO queue + dedicated thread, bounded
`offer` with timeout, per-packet try/catch) and
`InstrumentPartitionRouter` (owns N lanes, routes via
`Long.hashCode(instrumentToken) % laneCount` — deterministic, same token
always to the same lane). Decode was made single-threaded (one dispatcher
draining the ring buffer in strict FIFO order) specifically so that dispatch
order into lanes matches source order; striping happens post-decode, keyed by
the decoded packet's instrument token, not pre-decode at the envelope level
(Kite frames multiplex multiple instruments per frame). This is a deliberate
repurposing of the `workerThreads` config property (decode parallelism ->
lane/downstream parallelism), documented in code and `application.yml`.
New test `InstrumentPartitionRouterOrderingTest.java` (3 tests) proves
same-instrument FIFO ordering under concurrent submission, deterministic lane
assignment, and that one slow instrument does not block a fast one on a
different lane. Verified: 3/3 passing, full suite green.

**UPDATE (Phase 5 remediation pass, p0-kafka-canonical-key closed):** the
"NOT DONE / DEFERRED" framing below predates a subsequent fix and is now
**stale**. `PartitionKeyResolver.resolve(EventMetadata, PublishingMetricsRecorder)`
(`src/main/java/com/marketdata/publishing/kafka/PartitionKeyResolver.java`) is
the single source of truth for Kafka partition-key selection across every
Java publisher (`KafkaTickEventPublisher`, `KafkaDurableEventPublisher`,
`KafkaCandleCorrectionEventPublisher`) and returns the resolved **canonical
instrument id** (via `CanonicalInstrumentIdResolver`, an in-memory
provider-token -> canonical-id cache kept current via
`MappingChangedEvent`/`AFTER_COMMIT`) whenever one is available, falling back
to a provider-qualified token (`"kite:" + instrumentToken`, never a bare
numeric token) only on an unmapped-instrument cache miss — a metered,
rate-limited-warning fallback path, not silent. The Rust sidecar's
`KafkaEventPublisher::publish` (`rust/data-plane/src/kafka_publisher.rs`)
independently keys every event by `canonical_instrument_id` for the same
reason. See `docs/HISTORICAL_ARCHITECTURE_DECISIONS.md` section 1.2/2.1 for
the full before/after reconciliation of this item against the stale claims
immediately below (left in place, unedited, for historical record rather
than silently rewritten).

**NOT DONE / DEFERRED** *(superseded by the update above)*: Kafka partition key still uses the resolved,
validated provider `instrumentToken` rather than a distinct
"canonical instrument id" string field (see Section 10/12.1 below) — a
documented, deliberate triage decision, not an oversight.

## Section 5 — Rust canonical event completeness

**IMPLEMENTED AND VERIFIED.** `rust/data-plane/src/canonical.rs` rewritten:
added `CanonicalDepthLevel`/`CanonicalMarketDepth` (mirroring the decoder's
5-level bid/ask depth) and extended `CanonicalEvent` with
`last_traded_quantity`, `average_traded_price_paise`, `total_buy_quantity`,
`total_sell_quantity`, `open_interest_day_high`, `open_interest_day_low`, and
`depth: Option<CanonicalMarketDepth>` — all previously silently discarded by
`normalize()` despite being fully present in `kite_decoder::RawQuotePacket`.
Schema version bumped 1 -> 2 with a doc comment explaining exactly what
changed. Financial values remain fixed-point integers (`*_paise`), never
converted to floating point. Verified: `cargo test --workspace --release`
41 data-plane unit tests + 12 kite-decoder parity tests, all passing.

**NOT DONE**: a formally shared, versioned Java<->Rust binary schema
(Protobuf/Avro) — both languages still maintain independently-defined,
structurally-parallel types (Java `NormalizedTick`/`MarketEventEnvelope`, Rust
`CanonicalEvent`) rather than one generated/shared contract. No cross-language
golden-fixture test suite exists. This is a real, acknowledged gap — the field
*completeness* defect is fixed, the *shared-schema-enforcement* mechanism is
not built.

## Section 6 — Rust deduplication redesign

**IMPLEMENTED AND VERIFIED.** `rust/data-plane/src/dedup.rs` rewritten: the
fingerprint now covers `last_price_paise`, `last_traded_quantity`,
`average_traded_price_paise`, `volume_traded`, `total_buy_quantity`,
`total_sell_quantity`, `open_interest` (+ day high/low), the exchange
timestamp, and the full depth (both sides, all levels) — not just LTP/volume/
timestamp-in-seconds as before. An event is classified as a duplicate only
when *every* one of those fields is byte-for-byte identical to the previous
event for that instrument; any single-field change (including a depth-only
change) is never discarded. 12 new unit tests cover the mandate's exact
motivating example (same LTP+volume, changed bid) plus changed ask, changed
depth quantity, changed OI, missing-vs-present depth, cross-instrument
independence, and capacity-bounded eviction. **Documented limitation**: Kite
does not supply a provider sequence number, so an exact retransmission after a
process restart cannot be distinguished from a genuine identical snapshot —
called out explicitly in the module doc comment rather than papered over.
`pipeline.rs`'s call site updated to the new `is_duplicate(token, &event)`
signature. Verified: all 12 new + pre-existing dedup/pipeline tests passing.

## Section 7 — Rust instrument mapping

**NOT IMPLEMENTED (deferred).** `mapping.rs` remains a `RwLock<HashMap>`
keyed by `(provider, token)` with no mapping version, effective-date,
contract-validity, or snapshot/atomic-replacement lifecycle. Provider token is
still the only resolvable key. This was explicitly deprioritized this session
in favor of the dedup/canonical/validation correctness fixes (which cause
genuine silent data loss — the mandate's own stated top priority) given
limited remaining session time. Flagged here rather than silently dropped.

## Section 8 — Rust validation parity with Java

**IMPLEMENTED AND VERIFIED.** `rust/data-plane/src/validation.rs` expanded
from 4 rules (mapping existence, event type, positive LTP, non-negative
volume) to mirror every rule in Java's `com.marketdata.quality.rule` package:
- `PriceBoundsRule` -> `PriceOutOfBounds` (same Rs. 1 crore/share ceiling).
- `SpreadIntegrityRule` -> `ExcessiveAtpDivergence` (same 50% ATP-divergence
  threshold).
- `MonotonicVolumeRule` -> `ContinuityValidator::validate` /
  `VolumeDecreased` (same "volume never decreases intraday" rule, now
  stateful across events per instrument, mirroring Java's `TickSanityState`).
- `OpenInterestSanityRule` -> `OpenInterestCollapse` (same
  "previous OI > 100,000 collapsing to exactly 0" anomaly, same threshold).
- `TimestampFreshnessRule` -> `FutureTimestamp` / `StaleTimestamp` (same
  1500ms future-drift / 10000ms staleness thresholds).
- New, Rust-only additions beyond Java parity: OHLC internal-consistency
  check and depth validity (negative quantity/orders, crossed book), both
  event-type-aware (only applied when the tick type actually carries that
  data — Kite's LTP ticks legitimately report zero OHLC/no depth, which is
  correctly **not** misclassified as corrupt).
A rejected event is never silently dropped; it is not recorded as the new
continuity baseline either (mirrors Java semantics exactly). 20+ new unit
tests added. Verified: all passing in the same `cargo test --workspace
--release` run referenced above (53/53 total Rust tests, zero failures).

**NOT DONE**: a cross-language shared fixture suite proving Java and Rust
produce *identical* accept/reject decisions on the same inputs (both
validators were built to the same documented rule set and thresholds, but no
automated fixture runs both and diffs the outcome).

## Section 9 — Java-Rust live integration

**9.1 Remove synthetic production behavior — IMPLEMENTED AND VERIFIED.** The
wire protocol (`rust/sidecar/src/protocol.rs`) now has two distinct commands
instead of one ambiguous `ProcessBatch`: `ProcessRawFrames` (decodes real,
caller-supplied raw frame bytes — the production path, no synthesis) and
`GenerateSyntheticLoad` (explicitly documented TEST/BENCHMARK ONLY, still
synthesizes Kite LTP packets, used exclusively by
`RustSidecarLifecycleManagerIT`). The hardcoded default instrument mapping
(`256265 -> NSE:NIFTY50-INDEX`) seeded unconditionally at sidecar startup was
removed; the IT test now explicitly pushes that mapping via
`pushInstrumentMapping` before invoking `requestSyntheticLoad`, proving the
mapping table has no implicit production defaults. Java gained
`ControlMessage.ProcessRawFrames`/`GenerateSyntheticLoad` records and
`RustSidecarLifecycleManager.forwardRawFrames(List<byte[]>)` /
`requestSyntheticLoad(int)` methods. Verified: `cargo build --workspace` and
`cargo test --workspace --release` clean (53/53); Java
`mvnw -o test-compile`/`mvnw -o -q test` clean (zero regressions, confirmed
via surefire reports: no `Tests run:` line with nonzero Failures/Errors).

**9.2-9.3 Actual data path / exactly-one connection owner — NOT IMPLEMENTED.**
`forwardRawFrames` is a real, production-capable sidecar entry point, but
**no provider adapter calls it yet** — the live Kite WebSocket receive path
(`KiteLiveMarketDataProvider`/`KiteMarketDataAdapter`) does not forward raw
frames to Rust. Java remains the sole owner of the live WebSocket connection
(no competing-ownership risk), but the end-to-end
`WebSocket -> Rust decode -> Kafka` pipeline described in the mandate's
architecture diagram is not wired up. This is the single largest remaining
gap from this mandate and is called out here rather than claimed complete.

**9.4 Sidecar response multiplexing race — IMPLEMENTED AND VERIFIED**
(completed earlier in this session, prior to this remediation pass's Java
ingestion work): `RustSidecarClient.awaitNext()` fixed with proper
request/response correlation; verified via
`mvnw test -Dtest=RustSidecarLifecycleManagerIT` (2/2) and the full Rust suite
at that time (29/29, pre-dating this pass's additional 24 new Rust tests).

**9.5 Mapping synchronization — PARTIALLY IMPLEMENTED.** The hardcoded
default mapping is removed (see 9.1) and `InstrumentMapping` push/ack exists,
but there is still no mapping *version*, no mismatch detection, and no
"reject unknown/stale mapping with an explicit quality outcome" beyond the
existing `UnmappedInstrument` rejection (which does correctly fire for any
token with no mapping at all). Mapping versioning depends on Section 7
(deferred).

**9.6 Lifecycle — IMPLEMENTED AND VERIFIED (pre-existing from earlier
session)**: process startup, version handshake, heartbeat, crash detection,
bounded-restart with exponential backoff, and graceful shutdown were already
implemented and tested in `RustSidecarLifecycleManager`/
`RustSidecarLifecycleManagerIT` before this remediation pass; not re-verified
line-by-line here but not regressed (compile + IT test structure unchanged
apart from the renamed/added control messages).

## Explicitly deferred / out of scope this pass

- **Kafka canonical-key change** (mandate Sections 10.2/12.1): **superseded —
  see the update note under Section 4 above.** This item was subsequently
  closed in the Phase 5 remediation pass (`PartitionKeyResolver` now resolves
  the canonical instrument id as the Kafka partition key, falling back to a
  provider-qualified token only on an unmapped-instrument cache miss). Left
  below for historical record of the original triage decision, not as current
  status.
  Original (now-stale) text: provider `instrumentToken` (already
  resolved/validated through the instrument master, required `> 0` by the
  `Instrument` constructor) remains the Kafka partition key. It is stable and
  correct for ordering purposes, just not a distinct "canonical instrument id"
  string. Deferred in favor of the Rust dedup/canonical fixes, which prevent
  genuine silent data loss — the mandate's own highest stated priority.
  Flagged, not silently dropped.
- **Flink / Parquet / Iceberg** (mandate P2): **superseded — resolved.** This
  item was untouched at the time this document was written, but the
  subsequent Phase 5 Batch 5.2-5.7 effort (see
  `docs/archive/service-1-phase5/EXECUTION_TRACKER.md`) fully implemented and
  runtime-verified the bounded Flink `DatasetDerivationJob`, Iceberg RowDelta
  authoritative-replace writer, Iceberg compaction/manifest-rewrite/
  expire-snapshots maintenance, and the Parquet export writer (including a
  real end-to-end Flink-cluster run reaching `FINISHED` and a real Garage
  presigned-URL round-trip). Left below for historical record of the
  original triage decision, not as current status.
- **Rust instrument-mapping versioning** (Section 7): see above.
- **Cross-language golden fixtures / shared binary schema** (Sections 5.3,
  8.2): see above.

---

# Service 1 — Master Implementation Mandate: Verified Status

Honest, evidence-based status against the Master Implementation Mandate phases.
Classifications: IMPLEMENTED AND VERIFIED / PARTIALLY IMPLEMENTED / NOT IMPLEMENTED.

## Phase 1 — Baseline re-verification
**IMPLEMENTED AND VERIFIED.** `cargo test --workspace` from `rust/`: 29/29 passing
(12 kite-decoder parity tests, 17 new data-plane unit tests), zero regressions.
Existing Kafka producer config (`KafkaProducerConfig.java`, `KafkaTopicConfig.java`)
audited and confirmed already hardened (acks=all + idempotence, per-instrument
partition keys, explicit topic retention/compression) — no rework needed.

## Phase 2 — Rust data plane
**IMPLEMENTED AND VERIFIED (single-threaded, functional correctness only).**
New crate `rust/data-plane/` adds: canonical event model, instrument-mapping
trait (placeholder `InMemoryInstrumentMapper` — real IPC-fed implementation is
Phase 3 work, NOT done), validation (rejects, never silently drops), bounded
exact-duplicate detection, atomic metrics, a decode→normalize→validate→dedup
pipeline, and a real Kafka publisher (`kafka` crate, TLS disabled —
`openssl-sys` is unbuildable in this MinGW environment).

**Proven end-to-end, against a live `apache/kafka:3.9.0` broker (not mocked):**
`cargo run --release --bin publish_demo -- localhost:9092 20` published 20/20
decoded+normalized events with 0 errors; independently verified via
`kafka-console-consumer` (byte-identical JSON payloads) and `kafka-get-offsets`
(confirms 20 messages landed, single partition — correct, since the demo uses
one instrument token as key, proving per-instrument ordering works as designed).

**NOT DONE:** multi-threaded pipeline benchmark, CPU/memory/allocation
profiling, p50/p95/p99/p99.9 latency measurement for data-plane stages
(decode-only benchmark from the prior session is not sufficient evidence here).
Rust publisher durability (`RequiredAcks::One`) does not yet match Java's
acks=all+idempotence level — documented gap in `kafka_publisher.rs`.

## Phase 3 — Java-Rust sidecar integration
**NOT IMPLEMENTED.** No IPC, no process lifecycle management, no control-plane
protocol. This remains the largest gap per the mandate's own assessment.

## Phase 4 — Kafka hardening
**IMPLEMENTED AND VERIFIED (pre-existing).** Audited, not rewritten — already
production-grade from a prior session's "G8 fix."

## Phase 5 — Apache Flink
**NOT IMPLEMENTED.**

## Phase 6 — Parquet / Iceberg / Object storage
**PARTIALLY IMPLEMENTED — object storage layer only, verified.**

MinIO could not be used: the `minio/minio` Docker Hub image was withdrawn in
2025 (project archived, publisher moved distribution behind a commercial
"AIStor" license; `quay.io/minio/minio` now returns `401 UNAUTHORIZED` without
a paid subscription). Verified directly this session via failed `docker pull`
attempts against both registries.

**Substituted with Garage** (`dxflrs/garage:v1.0.1`, Apache-2.0, actively
maintained, genuine S3 API implementation) — documented as a deliberate,
justified substitution, not silently swapped.

Added to `docker-compose.yml` (service `garage`, healthchecked). Config
template committed at `infra/garage/garage.toml.example`; the real config
(with locally generated RPC/admin secrets) is generated into the gitignored
`infra/garage/garage.toml`. Single-node cluster layout applied
(`garage layout assign/apply`), bucket `market-data-lake` created, scoped
access key issued and granted read/write/owner on that bucket only.

**Verified with a real boto3 S3 client** (not a stub): `PutObject` →
`GetObject` → byte-for-byte content match → `ListObjectsV2` confirms the
object. This is genuine S3-compatible object storage, ready for Parquet/Iceberg
writers.

**NOT DONE:** Iceberg catalog, Iceberg tables, Parquet writer, any actual
Flink/Java/Rust code writing archive data into this bucket. The bucket exists
and is reachable; nothing yet writes real market data into it.

## Phases 7-10 — Historical/live integration, performance/capacity testing,
failure injection
**NOT IMPLEMENTED.**

## Environment notes
- MinGW-w64 GNU Rust toolchain only; no MSVC Build Tools — constrains which
  crates can be used (e.g. `kafka` crate with `default-features = false` to
  avoid `openssl-sys`; `rdkafka`/librdkafka avoided for the same reason).
- Garage secrets are generated locally per machine and gitignored
  (`infra/garage/garage.toml`, `.env` entries `DATALAKE_S3_*`). Never commit
  real values — only the `.example` templates are tracked.
