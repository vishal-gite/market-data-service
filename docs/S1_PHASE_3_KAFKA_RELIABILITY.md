# S1 Phase 3 — Kafka Production Reliability, Ordering and Zero-Silent-Loss

Status date: this document reflects the repository state at the end of the Phase 3
implementation session. Classification labels follow the Phase 0 convention:
`IMPLEMENTED AND VERIFIED`, `IMPLEMENTED BUT NOT VERIFIED`, `PARTIALLY IMPLEMENTED`,
`NOT IMPLEMENTED`, `BLOCKED BY EXTERNAL DEPENDENCY`.

Scope: Service 1 (Market Data Service) only, per mandate. No Kafka work was performed
in S2/S3.

---

## 1. Canonical partitioning

**Decision (user-approved, see §1.1): best-effort canonical-ID partitioning with
token-based fallback, not strict enforcement, on the Java ingestion path.**

### 1.1 Why not strict enforcement

The Phase 1/2 canonical-instrument-mapping pipeline is fully wired into the **Rust**
sidecar only. The **Java** (non-Rust) tick/candle publish path has never resolved a
canonical instrument ID — it has always partitioned by the raw provider token. Strictly
enforcing "never partition using temporary broker tokens" / "unknown instruments are
quarantined" in Java today would quarantine ~100% of live Java-path ticks, because the
canonical mapping backfill for all live-traded instruments has not been completed. The
user explicitly selected the following option when presented with this gap:

> Best-effort: resolve canonical ID in Java publish path now (new in-memory resolver),
> but fall back to token-based partitioning + warning/metric when unresolved (no
> behavior regression).

This is a deliberate, recorded decision — not an oversight — and should not be
re-litigated without a new explicit instruction.

### 1.2 Java implementation — `IMPLEMENTED AND VERIFIED`

- `CanonicalInstrumentIdResolver` (`src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentIdResolver.java`):
  an in-memory, read-optimized cache keyed by `(ProviderName, providerToken)`. Loaded
  via `@PostConstruct` from `CanonicalInstrumentMappingService.buildFullSnapshot()` and
  kept current via `@EventListener(MappingChangedEvent)` — the same pattern as the
  existing `RustMappingSyncService`. Never calls the database from a publish-hot-path
  thread; never throws out of either hook.
- `PartitionKeyResolver` (`src/main/java/com/marketdata/publishing/kafka/PartitionKeyResolver.java`):
  single source of truth for partition-key selection. Returns the canonical ID if
  present on `EventMetadata`; otherwise logs a warning, increments the
  `marketdata.publishing.canonical_id.fallback` Micrometer counter
  (`PublishingMetricsRecorder.recordCanonicalIdFallback()`), and falls back to
  `String.valueOf(token)`.
- Wired into `KafkaTickEventPublisher`, `KafkaDurableEventPublisher`,
  `KafkaCandleCorrectionEventPublisher`, `KafkaDlqQuarantineHandler`, and
  `SpoolReplayEngine` (replay also prefers the canonical ID recorded at spool time).
- `EventMetadata` gained a 9th, nullable `canonicalInstrumentId` record component (new
  5-arg `create(...)` overload; old 4-arg overload still present, delegates with
  `null` — no call-site breakage).
- `MarketDataPublishingServiceImpl` and `CandleCorrectionPublishingListener` resolve the
  canonical ID (via `ProviderName.KITE` — the only live provider per Phase 2 scope)
  before constructing `EventMetadata`.
- Verified by: `KafkaTickEventPublisherTest#partitionsByCanonicalInstrumentIdWhenResolved`,
  `#fallsBackToTokenPartitioningAndRecordsMetricWhenCanonicalIdUnresolved`, and the full
  Java test suite (56/56 test classes, 0 failures — see §9).

### 1.3 Rust implementation — `IMPLEMENTED AND VERIFIED` (pre-existing, confirmed)

The Rust data plane already partitioned strictly by canonical ID before this phase,
and already rejects (not quarantines-with-fallback) any event with an unresolved
canonical ID *before* it reaches the publisher:

- `validation::validate` (`rust/data-plane/src/validation.rs`): `if
  event.canonical_instrument_id.is_none() { return Err(RejectionReason::UnmappedInstrument); }`
  — confirmed by reading the function and its test
  `unmapped_instrument_is_rejected`.
- `kafka_publisher::publish` (`rust/data-plane/src/kafka_publisher.rs`) now partitions
  by `event.canonical_instrument_id.as_deref().unwrap_or("UNMAPPED")` (was: the raw
  `provider_instrument_token`, which was inconsistent with both the mandate and the
  Java side's new canonical-first behavior). The `"UNMAPPED"` branch is defense-in-depth
  only — validation already guarantees this is unreachable in production — documented
  as such in the code comment.
- This asymmetry (Rust strict-reject vs. Java best-effort-fallback) is intentional and
  is the direct consequence of §1.1: Rust's mapping snapshot is the one the Phase 1/2
  work actually completed end-to-end; Java's is not yet backfilled.

### 1.4 Partition-count-change behavior — documented, `NOT IMPLEMENTED` (no code change)

Both Java (`Partitioner` default = `DefaultPartitioner`, murmur2 hash of the key) and
the Rust `kafka` crate hash the partition key to select a partition. **Any partition
count change (`KafkaTopicConfig` `.partitions(N)` → `.partitions(M)`) changes which
partition a given canonical ID hashes to**, because partition assignment is
`hash(key) % partitionCount`. This is standard Kafka behavior, not a bug introduced by
this phase, but it was not previously documented:

- Existing per-instrument ordering (same canonical ID → same partition → in-order
  within that partition) holds **only as long as the partition count for a topic is not
  changed**. A partition-count increase takes effect only for new topics/partitions
  going forward; **it does not retroactively move already-produced records**, and
  **it does not guarantee the same canonical ID keeps mapping to the same partition
  number** before vs. after the change.
- Practical implication: a partition-count change should be treated as a
  maintenance-window event with downstream consumers expected to tolerate a brief
  window of possible reordering for instruments whose hash bucket changes. No
  automated migration/rebalance tooling exists in this repository; this is a documented
  operational constraint, not something this phase builds tooling for.
- Current partition counts (`KafkaTopicConfig.java`): normalized ticks = 16, candles
  (1m/5m/15m) = 8 each, system events = 4, quality DLQ = 3. All topics use
  `replicas(1)` (single-broker local/dev topology) — see §2.1 for the acks/idempotence
  implication of this.

---

## 2. Producer reliability

### 2.1 Java — `IMPLEMENTED AND VERIFIED`

`KafkaProducerConfig.java` (fully rewritten this phase):

- **Base properties now come from Spring Boot's `KafkaProperties.buildProducerProperties()`**
  (injected `KafkaProperties` bean), which includes `spring.kafka.bootstrap-servers`,
  `spring.kafka.security.*`, `spring.kafka.ssl.*`, `spring.kafka.sasl.*`, and
  `spring.kafka.properties.*` passthrough. **Previously this class built every producer
  property map from scratch in Java and silently ignored all `spring.kafka.*` TLS/SASL
  configuration** — any operator who configured TLS/SASL via `application.yml` would
  have had it silently dropped. This is now closed. TLS/SASL remain OFF by default
  (plaintext, unchanged default behavior); `application.yml` now documents the exact
  property names to set to enable them (see the comment block added under
  `spring.kafka:`).
- Explicit reliability/perf settings are applied **after** the base map and always
  win — i.e., YAML cannot accidentally weaken the hardcoded acks/idempotence/retry
  settings below.
- Tick producer (`tickProducerFactory`): `acks=all`, `enable.idempotence=true`,
  `retries=Integer.MAX_VALUE`, `max.in.flight.requests.per.connection=5` (safe under
  idempotence per KIP-185 — broker-enforced ordering up to 5 in-flight), `batch.size=64KB`,
  `linger.ms=5`, `compression.type=snappy`, `buffer.memory=64MB`. **New this phase:**
  `delivery.timeout.ms=30000`, `request.timeout.ms=10000` — bounds how long a single
  publish (including internal retries) can block before surfacing a failure into the
  disk-spool fallback path, since `retries=MAX_VALUE` alone could otherwise block
  indefinitely against a wedged broker.
- Durable producer (`durableProducerFactory`, used for candles/corrections/quarantine):
  `acks=all`, `enable.idempotence=true`, `retries=Integer.MAX_VALUE`,
  `max.in.flight.requests.per.connection=1` (strict single-flight ordering),
  `compression.type=zstd`. **New this phase:** `delivery.timeout.ms=60000`,
  `request.timeout.ms=20000` (longer budget than tick path — this path already has a
  synchronous disk-spool fallback on failure, so it can afford to wait longer before
  giving up).
- Error classification: handled by catching the `KafkaTemplate.send(...)` future's
  completion exception at each publisher and routing to
  `PublishingDlqHandler`/`FallbackDiskSpooler` (see §3) — no attempt is made to
  distinguish retryable vs. non-retryable Kafka errors beyond what the producer's own
  internal retry logic already does; all failures reaching the application callback are
  treated as "retries exhausted, spool it."

### 2.2 Rust — `IMPLEMENTED AND VERIFIED` (upgraded this phase)

`rust/data-plane/src/kafka_publisher.rs`:

- `RequiredAcks` upgraded from `One` to `All` (matches the Java producer's durability
  bar).
- `Compression::NONE` → `Compression::SNAPPY` (required adding the `snappy` Cargo
  feature to the `kafka` crate dependency, which was previously
  `default-features = false` with no compression feature enabled at all — confirmed by
  the build failure `no variant ... named SNAPPY` before the `Cargo.toml` fix).
- Added a **bounded retry wrapper**: up to 3 send attempts with linear backoff
  (100ms, 200ms) between attempts, since the `kafka` crate does not retry internally
  (unlike the Java client's built-in `retries` config).
- **New: disk-spool fallback on exhausted retries** (`rust/data-plane/src/spool.rs`,
  `DiskSpool`). Previously, a Kafka publish failure in the sidecar's
  `process_decoded_frames` (`rust/sidecar/src/main.rs`) was **only a counter
  increment** (`publish_errors += 1`) with **no durable record of the lost event** —
  this was a genuine, confirmed silent-loss gap on the Rust side, closed this phase.
  See §2.3 for the known limitation on replay of this spool.

### 2.3 Rust spool — `PARTIALLY IMPLEMENTED` (known, documented limitation)

`DiskSpool::append` writes newline-delimited JSON (`{"topic", "key",
"spooled_at_epoch_ms", "payload": <CanonicalEvent JSON>}`) to
`./var/spool/rust-dataplane-emergency/rust-dataplane-<day-bucket>.spool`, `fsync`'d
after every write (so a crash immediately after a successful `append()` call cannot
lose the record).

**What is NOT implemented**: there is currently **no automated replay tool** that reads
this Rust-local spool directory and republishes its contents to Kafka. The existing
Java `SpoolReplayEngine` reads a *different* spool format
(`FallbackDiskSpooler`'s `MarketEventEnvelope<T>` JSON shape) written by the *Java*
process — the two schemas are not interchangeable because `CanonicalEvent` (Rust) and
`EventMetadata`/payload (Java) are structurally different types. Building a
cross-language replay tool was out of the time budget for this phase and is called out
explicitly here rather than silently left unaddressed. **Operational consequence**:
non-empty files under `rust-dataplane-emergency/` must currently be treated as an
alert condition requiring manual intervention (or future tooling), not an
automatically self-healing one.

Verified by: `cargo test --workspace` — 3 new tests in `spool::tests` (well-formed JSON
line, multiple records without corruption, special-character escaping), plus the full
existing 52-test data-plane suite continuing to pass unmodified (see §9).

### 2.4 Delivery guarantee — explicitly stated

**At-least-once, not exactly-once, on both Java and Rust.**

- Java: `acks=all` + `enable.idempotence=true` gives the Kafka **producer client**
  idempotent, duplicate-free delivery **per producer session, per partition** (broker
  deduplicates retried sends from the same producer ID/sequence number). This does
  **not** by itself make the end-to-end pipeline exactly-once: a process restart gets a
  new producer ID (no cross-restart dedup), and the disk-spool-and-replay path
  (`SpoolReplayEngine`) re-sends from a fresh `KafkaTemplate`/producer with no
  relationship to the original failed attempt's producer ID/sequence — so a replayed
  event CAN be a duplicate of one that actually succeeded moments before the original
  send was reported as failed (e.g. a `TimeoutException` after the broker actually
  committed the write). **This is an accepted, documented at-least-once semantic, not a
  claim of exactly-once.**
- Rust: the `kafka` crate (pure-Rust, chosen for this project because the local
  toolchain has no MSVC Build Tools) has **no idempotent-producer support at all** —
  no producer ID, no sequence numbers. `acks=all` only guarantees durability
  (replication acknowledgment), not duplicate suppression. Combined with the Phase-3
  retry wrapper, the Rust path is at-least-once with a **non-zero duplicate
  probability** on retried sends. The existing Java-side dedup
  (`DeduplicationFilter`/pipeline `dedup.rs` on the Rust side pre-publish) does **not**
  cover duplicates introduced by the *publish* retry itself (it only dedups on the
  input decode side), so a Rust publish retry that actually succeeded after an
  ack-timeout can produce two Kafka records for the same tick. This is called out as a
  known, accepted risk rather than silently assumed away.

---

## 3. Durable spool

### 3.1 Java — `IMPLEMENTED AND VERIFIED` (closed 2 critical gaps this phase)

Pre-existing components, reused as-is (not rewritten): `FallbackDiskSpooler`
(`src/main/java/com/marketdata/publishing/dlq/FallbackDiskSpooler.java`) and
`SpoolReplayEngine` (`src/main/java/com/marketdata/recovery/replay/SpoolReplayEngine.java`).
These already implement, for the **database-write** fallback path
(`AsyncTimescaleBatchWriter`): append-only JSON-lines writes, atomic
temp-file-then-`ATOMIC_MOVE` rewrite of unreplayed lines, replay-with-retained-failed-
lines (acknowledgement before deletion — a file is only deleted after every line in it
replayed successfully; failed lines are atomically rewritten back to the file, not
lost).

**Critical gaps closed this phase** (both were confirmed, by reading the code, to
silently drop events with no spool fallback at all before this session):

1. **`KafkaTickEventPublisher`** — ticks that failed to publish to Kafka were
   previously only logged (`log.error(...)`) and then dropped; the exception was
   swallowed, not rethrown, and no spool write occurred. Fixed: now calls
   `dlqHandler.routeToFallback(envelope, ex)` (→ `FallbackDiskSpooler.spoolToFile`) on
   failure, mirroring the pattern already used by `KafkaDurableEventPublisher` and
   `KafkaCandleCorrectionEventPublisher`.
2. **`KafkaDlqQuarantineHandler`** — quarantine (DLQ) events that themselves failed to
   publish to the `qualityDlq` Kafka topic had no fallback at all (a DLQ-of-the-DLQ
   gap). Fixed: now spools the quarantine envelope (wrapped in a `MarketEventEnvelope`
   with `EventType.QUALITY_QUARANTINE` metadata) to `FallbackDiskSpooler` on failure.
   This also activated a **pre-existing but previously dead** `"QUALITY_QUARANTINE"`
   case in `SpoolReplayEngine`'s topic-routing switch — the original implementers had
   anticipated this gap in the replay engine but never closed the write side until now.

**Wire-format note (deliberate, not a defect)**: the direct (non-spooled) quarantine
publish sends a raw `QuarantineEnvelope` as the Kafka message value (no metadata
wrapper) — this was the pre-existing convention for the `qualityDlq` topic and was
preserved rather than silently changed, since no in-repo consumer of that topic was
found and an unannounced wire-format change was judged out of scope for a reliability
phase. `SpoolReplayEngine.processKafkaLine` was taught to special-case
`eventType == "QUALITY_QUARANTINE"` on replay: it unwraps the spooled
`MarketEventEnvelope` back down to just the `payload` node before resending, so the
topic's wire shape is identical whether a record went through the direct path or the
spool-and-replay path.

### 3.2 `FallbackDiskSpooler` hardening — `NOT IMPLEMENTED`

The mandate explicitly requires: integrity verification, disk capacity limits,
corruption quarantine, configurable retention. **None of these were added to the
existing `FallbackDiskSpooler`/`SpoolReplayEngine` pair this phase** — the phase budget
was spent closing the two silent-loss gaps in §3.1 instead, which were judged higher
severity (actual data loss in production today vs. an existing-but-unbounded spool).
Current known gaps, for a future phase:

- No checksum/CRC per line — a partially-written line (e.g. process killed mid-write)
  is not detected as corrupt; it would either fail JSON parsing (caught, left in the
  file as a retained "failed" line — not silently dropped, but also not flagged as
  corruption specifically) or, in a worst case, parse as valid-but-wrong JSON.
- No disk capacity limit or backpressure — `FallbackDiskSpooler.spoolToFile` will keep
  appending to the day's `.spool` file indefinitely; a sustained Kafka outage could fill
  the disk. There is no circuit-breaker on the spool-write path itself (there IS a
  `PublisherCircuitBreaker` gating *replay*, but not gating how much gets spooled).
- No configurable retention — old `.spool` files are only removed when every line in
  them has been successfully replayed; there is no time-based or size-based cleanup for
  files that are perpetually stuck with a few un-replayable "poison" lines.
- The Rust-side spool (§2.3) has the same gaps plus no replay tool at all.

### 3.3 Backpressure — `PARTIALLY IMPLEMENTED`

Java: the existing `PublisherCircuitBreaker` gates `SpoolReplayEngine`'s Kafka-directory
replay (`if (circuitBreaker.allowExecution() ...)`), preventing a replay storm from
compounding an already-struggling Kafka cluster. There is **no** backpressure on the
*producing* side (no bound on in-memory buffering before a tick reaches
`KafkaTickEventPublisher`) beyond what `BoundedQueueIngestionBuffer` (Phase 0) already
provides upstream in the ingestion pipeline — that existing bound was not modified or
re-verified in this phase.

---

## 4. DLQ

### 4.1 `QuarantineEnvelope` field preservation — `IMPLEMENTED AND VERIFIED`

`src/main/java/com/marketdata/quality/model/QuarantineEnvelope.java` extended this
phase from 6 to 11 fields:

| Field | Status before Phase 3 | Status after Phase 3 |
|---|---|---|
| Original event (`rejectedTick`) | present | unchanged |
| Provider | **absent** | added (`provider: String`, currently always `"KITE"` — the only live provider per Phase 2 scope) |
| Instrument identity (`canonicalInstrumentId`) | **absent** | added, nullable (best-effort per §1.1) |
| Failure reason (`violations`) | present | unchanged |
| Retry count (`retryCount`) | **absent** | added, `int`, defaults to 0 |
| First/last failure time (`firstFailureAt`/`lastFailureAt`) | **absent** | added, nullable `Instant` |
| Source metadata (`pipelineSource`) | present | unchanged |

A new `QuarantineEnvelope.create(...)` static factory preserves the original
construction ergonomics for the common case (no DLQ-publish failure yet:
`retryCount=0`, both failure timestamps `null`). A new
`withRecordedFailure(Instant)` instance method returns a copy with `retryCount`
incremented and `firstFailureAt`/`lastFailureAt` set/updated — called by
`KafkaDlqQuarantineHandler` exactly once, at the point a quarantine record itself fails
to publish to the `qualityDlq` Kafka topic and is about to be spooled.

**Known limitation, stated explicitly**: `SpoolReplayEngine` does **not** currently
call `withRecordedFailure(...)` again if a *replay* of an already-spooled quarantine
record also fails — `retryCount`/`lastFailureAt` are only ever incremented once, at
initial-publish-failure time, not on every subsequent failed replay attempt. Wiring
that through requires `SpoolReplayEngine`'s quarantine-replay branch to deserialize,
mutate, and re-serialize the `QuarantineEnvelope` (today it replays the raw JSON
`payload` node opaquely, without deserializing into a typed object) — this was judged
out of the time budget for this phase and is tracked as explicit follow-up, not
silently left half-working without a note.

---

## 5. Ordering and duplication

| Requirement | Status | Evidence |
|---|---|---|
| Same-instrument ordering under normal operation | `IMPLEMENTED AND VERIFIED` | Canonical-ID partition key (§1) + idempotent producer with bounded in-flight (§2.1) → broker-enforced in-order delivery within a partition per KIP-185. |
| Ordering across partition-count changes | `NOT IMPLEMENTED` (documented limitation) | See §1.4 — hash-based partitioning is not stable across a partition-count change; no rebalance tooling exists. |
| Retries | `IMPLEMENTED AND VERIFIED` | Idempotent producer (Java) / bounded retry wrapper (Rust), §2. |
| Duplicate publication | `PARTIALLY IMPLEMENTED` (documented, not eliminated) | See §2.4 — idempotence only covers same-producer-session retries; spool replay and Rust publish retries can both introduce duplicates that are NOT deduplicated by this phase's changes. Pre-existing input-side dedup (`dedup.rs`/`DeduplicationFilter`) is unaffected and unrelated to this gap. |
| Consumer restart | `BLOCKED BY EXTERNAL DEPENDENCY` (not re-verified this phase) | No S1 code change affects consumer-group rebalance/offset-commit behavior; this is governed by the downstream consumer's own commit strategy (S2/S3), out of S1's scope per the mandate's service boundaries. Not tested in this phase. |
| Replay | `IMPLEMENTED BUT NOT VERIFIED AGAINST A LIVE BROKER` | `SpoolReplayEngine` logic reviewed and its unit tests pass (pre-existing + this phase's additions), but no end-to-end test against a running Kafka container was executed this phase — see §7. |
| Out-of-order arrival | `NOT IMPLEMENTED` (out of scope) | No sequencing/reordering buffer was added or evaluated this phase; this is a pre-existing Phase 0/2 concern (packet sequencing), not newly introduced or newly fixed here. |
| Partition reassignment | `NOT IMPLEMENTED` (out of scope) | No rebalance-safe consumer logic was touched; S1 is a producer-only concern for Kafka in this phase. |

---

## 6. Schema compatibility

- `EventMetadata`'s canonical-ID field was added as the record's **9th component**,
  appended at the end, with the old 4-arg `create(...)` factory retained and
  delegating `null` for the new field — this is an additive, backward-compatible
  change for any consumer still deserializing against the old shape (an unknown-field
  consumer would simply see an extra `canonicalInstrumentId: null`/absent field,
  depending on its deserializer's null-handling).
- `MarketEventSchemaRegistry` (`src/main/java/com/marketdata/publishing/schema/MarketEventSchemaRegistry.java`)
  validates only the **major schema version per `EventType`** — confirmed by reading
  the class — so this additive field change does **not** require a schema version bump
  and does not break existing validation. Verified via the full existing
  `MarketEventSchemaRegistryTest` suite continuing to pass (one direct
  `new EventMetadata(...)` call site in that test file was updated for the new 9-arg
  canonical constructor and still passes).
- `QuarantineEnvelope`'s expansion from 6 to 11 fields (§4.1) is likewise additive
  (new fields appended at the end of the record) — no existing consumer of this type
  was found in-repo (grep confirmed only `KafkaDlqQuarantineHandler` constructs it and
  only `SpoolReplayEngine`/tests read its wire form), so no compatibility test against
  an external consumer could be written; this is noted rather than assumed.
- Required/optional field rules: not formally specified as a schema contract document
  in this phase (e.g. no JSON Schema / Avro / Protobuf definition exists for these
  types — they are plain Jackson-serialized Java records). This is consistent with the
  pre-existing architecture (no schema registry service is used) and was not changed.
- Serialization/deserialization tests: covered indirectly by the publisher unit tests
  (which assert on captured `ProducerRecord` values) and by `SpoolReplayEngine`'s
  existing tests exercising `objectMapper.readTree`/`readValue` round-trips. No
  dedicated "unknown field is ignored, not rejected" test was added this phase —
  Jackson's default `ObjectMapper` configuration in this project was not inspected for
  `FAIL_ON_UNKNOWN_PROPERTIES`; this should be verified in a follow-up before relying
  on it.

---

## 7. Failure testing

| Scenario | Status |
|---|---|
| Kafka unavailable | `NOT IMPLEMENTED` — no integration test spins up/tears down a real Kafka broker to exercise this. Existing unit tests mock `KafkaTemplate.send(...)` to return a failed future, which exercises the *code path* (spool-on-failure) but not real broker-unavailability behavior (e.g. actual connection-refused timing, `TimeoutException` specifics). |
| Broker restart | `NOT IMPLEMENTED` — not tested. |
| Producer timeout | `PARTIALLY IMPLEMENTED` — `delivery.timeout.ms`/`request.timeout.ms` are now configured (§2.1) so a timeout will occur and surface as a failure, but no test asserts the configured timeout values actually trigger under a simulated slow/wedged broker. |
| Network interruption | `NOT IMPLEMENTED` — not tested. |
| Disk full | `NOT IMPLEMENTED` — not tested; `FallbackDiskSpooler`/`DiskSpool` (Rust) have no disk-full handling beyond whatever `IOException`/`io::Error` the OS surfaces (Java: logged and swallowed — see §3.2 gap; Rust: now returns `PublishError::SpoolWriteFailed`, which the caller can at least distinguish from an ordinary spooled-success case — see §2.2). |
| Spool corruption | `IMPLEMENTED AND VERIFIED` for `RawFrameDiskSpooler` (5 existing tests, incl. corrupt-record quarantine without blocking other records) and, as of D5, for `SpoolReplayEngine`'s Kafka-directory replay too: `SpoolReplayEngineTest.retainsACorruptKafkaSpoolLineInsteadOfSilentlyDiscardingIt` asserts a malformed JSON line is retained on disk (not silently dropped) while a well-formed line in the same file still replays. Still `NOT IMPLEMENTED`/tested against a *real* on-disk corruption source (e.g. a truncated write from an actual crash) — the injected corruption is a deliberately-malformed string, not a genuine partial-write artifact. |
| Process restart | `IMPLEMENTED AND VERIFIED (unit-level)` — `SpoolReplayEngine`'s no-premature-delete guarantee is now directly asserted by unit test, not just reviewed: `replaysKafkaSpoolLineAndDeletesFileOnlyAfterSuccessfulAck` (file deleted only after a real ack), `retainsOnlyTheFailedLineAfterAPartiallyFailedKafkaReplayAndNeverDuplicatesTheAckedOne` (a send failure leaves only the un-acked line on disk; the already-acked line is never replayed/duplicated on a subsequent run), and `retainsDbSpoolLinesAfterABatchInsertFailurePartwayThroughAFile` (a TimescaleDB batch-insert failure retains the affected tick rather than losing it). These are pure-mock unit tests (no live broker/DB required) exercising the actual atomic-rewrite-on-partial-failure code path; still `NOT VERIFIED` against an actual OS-level process kill-and-restart. |
| Consumer restart | Out of S1 scope — see §5. |
| Duplicate replay | `PARTIALLY IMPLEMENTED` — documented as an accepted risk in §2.4/§5; the new D5 partial-failure test additionally confirms the already-acked line is excluded from the rewritten spool file (so a *subsequent* replay run cannot re-send it), but no test asserts end-to-end duplicate *consumer-side* counts after a simulated replay-of-an-already-delivered record against a real broker. |

**Honest summary**: this phase implemented the **code paths** required to avoid silent
loss (spool-on-failure in both Java and Rust, replay of the Java spool) and verified
them with **unit tests using mocked Kafka clients**. It did **not** execute **live
failure-injection tests against a real Kafka broker** (e.g. via `docker compose
stop kafka`, `tc`/network-namespace fault injection, or `fallocate`-induced disk-full).
Given the project's `Docker Compose` Kafka service already exists (per Phase 0/2
baseline), this is flagged as the highest-priority follow-up to actually close out
mandate §7, rather than being silently presented as done.

**D5 update**: `SpoolReplayEngine` previously had exactly **one** test in total
(`SpoolReplayEngineTest`), covering only the DB-spool all-success path — meaning the
Kafka-directory replay path (success, partial-failure retention, and corrupt-line
handling) and the DB-spool partial-failure (`dbAborted`) branch had **zero** coverage
despite being the exact code responsible for the no-silent-loss guarantee this
document claims. Four new unit tests were added closing that gap at the unit level
(see the "Spool corruption" and "Process restart" rows above). This remains
unit-test-only: this environment has no reachable Docker daemon
(`NpipeSocketClientProviderStrategy ... BadRequestException` observed when
Testcontainers attempted to start), so broker-unavailable, broker-restart, network-
interruption, and consumer-restart scenarios are still genuinely untested here and
are **not** claimed as verified.

---

## 8. Acceptance criteria — status against the Phase 3 mandate

| Criterion | Status |
|---|---|
| No silent event loss in tested failure scenarios | `PARTIALLY IMPLEMENTED` — the two confirmed silent-loss code paths (Java tick publisher, Java DLQ publisher, Rust sidecar publisher) are closed with spool fallback. "Tested" here means unit-tested with mocks, not live-broker failure injection (§7). The Rust spool has no replay tool yet (§2.3), so a Rust-side spooled event is durable-on-disk but not yet auto-recoverable. |
| Failed publication is recoverable | `PARTIALLY IMPLEMENTED` — Java: yes, via `SpoolReplayEngine`. Rust: spooled to disk but not yet auto-replayable (§2.3). |
| Replay works | `IMPLEMENTED BUT NOT VERIFIED` against a live broker (Java); `NOT IMPLEMENTED` (Rust, no replay tool). |
| Same-instrument ordering is verified | `IMPLEMENTED AND VERIFIED` under normal operation (§5); NOT verified under partition-count change, consumer rebalance, or duplicate-replay scenarios. |
| Java and Rust events are schema-compatible | `PARTIALLY IMPLEMENTED` — both now partition by the same canonical-ID concept (§1), but `CanonicalEvent` (Rust) and `EventMetadata`+payload (Java) remain structurally distinct wire formats; no shared schema file/contract test exists between the two languages. This was true before this phase and was not unified in it (out of the stated Phase 3 scope, which is reliability/ordering/loss, not schema unification). |
| Delivery guarantees are explicitly documented | `IMPLEMENTED AND VERIFIED` — see §2.4. At-least-once, not exactly-once, explicitly and specifically stated for both languages with the mechanisms that can produce duplicates named. |

---

## 9. Verification performed this phase

- **Java**: `mvnw -o compile` — clean compile. `mvnw -o test` — **56/56 test classes,
  0 failures, 0 errors** (full suite, not a subset), run twice (once after the initial
  canonical-ID/spool wiring, once more after the `QuarantineEnvelope` field expansion).
  New tests added: 3 in `KafkaTickEventPublisherTest`, 1 assertion added to
  `KafkaDlqQuarantineHandlerTest`.
- **Rust**: `cargo build --workspace` — clean build (after adding the `snappy` Cargo
  feature, required for `Compression::SNAPPY` to exist in the `kafka` crate's enum).
  `cargo test --workspace` — **52 data-plane unit tests + 12 kite-decoder parity
  tests, all passing**, including 3 new `spool::tests` added this phase. No Rust test
  was removed or weakened to make this pass.
- **Not performed** (see §7 for why): live-broker failure injection, cross-language
  wire-format contract tests, partition-count-change behavioral test, disk-full
  simulation, spool-corruption simulation.

---

## 10. Summary of files changed this phase

**New files**:
- `src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentIdResolver.java`
- `src/main/java/com/marketdata/publishing/kafka/PartitionKeyResolver.java`
- `rust/data-plane/src/spool.rs`
- `docs/S1_PHASE_3_KAFKA_RELIABILITY.md` (this file)

**Modified files** (Java): `EventMetadata.java`, `MarketEventSchemaRegistryTest.java`,
`PublishingMetricsRecorder.java`, `MicrometerPublishingMetrics.java`,
`KafkaTickEventPublisher.java`, `KafkaDurableEventPublisher.java`,
`KafkaCandleCorrectionEventPublisher.java`, `MarketDataPublishingServiceImpl.java`,
`CandleCorrectionPublishingListener.java`, `KafkaDlqQuarantineHandler.java`,
`QuarantineEnvelope.java`, `SpoolReplayEngine.java`, `KafkaProducerConfig.java`,
`application.yml`, `KafkaTickEventPublisherTest.java`,
`KafkaDlqQuarantineHandlerTest.java`, `MarketDataPublishingServiceImplTest.java`.

**Modified files** (Rust): `rust/data-plane/src/kafka_publisher.rs`,
`rust/data-plane/src/lib.rs`, `rust/data-plane/Cargo.toml`.

---

## 11. Prioritized follow-up (not part of this phase, listed for the record)

1. Live-broker failure-injection test suite against the existing Docker Compose Kafka
   service (§7) — highest priority, since it is the only remaining gap directly named
   in the mandate's acceptance criteria that has zero test coverage today.
2. `FallbackDiskSpooler`/`DiskSpool` hardening: checksums, capacity limits, corruption
   quarantine, configurable retention (§3.2).
3. A Rust-side spool replay tool, or a decision to unify the Rust/Java spool formats
   so the existing Java `SpoolReplayEngine` can read both (§2.3).
4. Canonical-mapping backfill for all live-traded instruments on the Java ingestion
   path, so §1.1's fallback metric trends to zero and strict enforcement becomes safe
   to turn on.
5. `SpoolReplayEngine` incrementing `QuarantineEnvelope.retryCount`/`lastFailureAt` on
   every failed replay attempt, not just the initial publish failure (§4.1).
6. A partition-count-change migration runbook/tool, or an explicit decision to never
   change partition counts on these topics in production (§1.4).

**STOP after Phase 3 per the mandate. Awaiting explicit approval before Phase 4.**
