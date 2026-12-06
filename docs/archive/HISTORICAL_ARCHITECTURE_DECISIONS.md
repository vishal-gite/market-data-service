# Historical Architecture Decisions — Gap 4: Canonical Contract Identity Reconciliation

**Deliverable G** (per `docs\HISTORICAL_IMPLEMENTATION_ROADMAP.md`). Documentation-only
output: no source code was changed to produce this document. All claims below are
verified directly against the current repository source (`git log` HEAD at time of
writing) and the migration SQL, not against prior documentation's self-description.

---

## 1. Current implemented identity model (verified against source)

### 1.1 Canonical instrument identity (`com.marketdata.instrument.canonical`)

- **`canonical_instruments`** (`src/main/resources/db/migration/V11__canonical_instrument_mapping.sql`)
  — one row per provider-agnostic canonical instrument, keyed by a deterministic
  `canonicalInstrumentId` (UUID).
- **`CanonicalInstrumentIdGenerator.generate(CanonicalInstrumentAttributes)`**
  (`src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentIdGenerator.java`)
  derives the id via `UUID.nameUUIDFromBytes(identityKey.getBytes(UTF_8))`, where
  `CanonicalInstrumentAttributes.identityKey()`
  (`src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentAttributes.java:40-52`)
  builds the key as:

  ```
  exchange | segment | instrumentClass | underlying | expiryDate | strikePrice | optionType | tradingSymbol
  ```

  (all components uppercased/trimmed; strike price stripped of trailing zeros; empty
  string for absent components). This makes canonical-id creation idempotent: the
  same logical instrument, registered twice from the same or different providers,
  always yields the identical UUID.
- **`provider_instrument_mappings`** — versioned, append-only mapping from
  `(provider, providerInstrumentId)` → `canonicalInstrumentId`, with
  `mapping_version`, `mapping_status` (ACTIVE/SUPERSEDED/REVOKED/EXPIRED),
  `validation_status`, and `effective_from`/`effective_to`. A partial unique index
  (`uq_provider_mapping_active`) enforces at most one active mapping per
  `(provider, token)` at the database level. `ProviderInstrumentMapping.isResolvableAt(Instant)`
  is the single gate for resolution; invalid/expired/revoked mappings never
  silently resolve.
- **`mapping_sync_log`** — append-only, `BIGSERIAL sync_version`, backbone of the
  Java→Rust `MappingSnapshot`/`MappingDelta` sync protocol
  (`rust/data-plane/src/mapping.rs`, `RustMappingSyncService`).

Full design detail: `docs\S1_PHASE_1_MAPPING.md` (read in full for this reconciliation;
its description of the schema, idempotency, versioning, and sync protocol was verified
against the migration file and the `com.marketdata.instrument.canonical` package and is
accurate as a description of that subsystem in isolation).

### 1.2 Hot-path wiring — VERIFIED AS CURRENTLY WIRED (not merely a side table)

Contrary to what `docs\S1_IMPLEMENTATION_STATUS.md` and the recorded session todo
`p0-kafka-canonical-key` state (see §2 below), the canonical id **is** wired into the
live Kafka partitioning hot path today, on both the Java and Rust sides:

- **`CanonicalInstrumentIdResolver`**
  (`src/main/java/com/marketdata/instrument/canonical/CanonicalInstrumentIdResolver.java`)
  is a read-optimized, in-memory `ConcurrentHashMap<String,String>` cache
  (`(provider, providerInstrumentId) -> canonicalInstrumentId`), loaded from a full
  snapshot at startup (`@PostConstruct loadInitialSnapshot()`) and kept current via
  `@TransactionalEventListener(phase = AFTER_COMMIT) onMappingChanged(MappingChangedEvent)`.
  It never performs a per-tick DB/REST call — lookups are pure in-memory map reads.
- **`MarketDataPublishingServiceImpl.publishNormalizedTick`/`publishFinalizedCandle`**
  (`src/main/java/com/marketdata/publishing/service/MarketDataPublishingServiceImpl.java:62-96`)
  calls `canonicalIdResolver.resolve(ProviderName.KITE, tick.instrumentToken())` and
  passes the result into `EventMetadata.create(..., canonicalId)`
  (`EventMetadata` carries a `canonicalInstrumentId` field,
  `src/main/java/com/marketdata/publishing/model/EventMetadata.java:8-17`).
- **`PartitionKeyResolver.resolve(EventMetadata, PublishingMetricsRecorder)`**
  (`src/main/java/com/marketdata/publishing/kafka/PartitionKeyResolver.java`) is the
  single source of truth for Kafka partition-key selection across all Service 1
  Java publishers (`KafkaTickEventPublisher`, `KafkaDurableEventPublisher`,
  `KafkaCandleCorrectionEventPublisher`): it returns `metadata.canonicalInstrumentId()`
  when present, and only falls back to a provider-qualified token
  (`"kite:" + instrumentToken`, as of the D1 fix) on a cache miss — recording a metric
  (`recordCanonicalIdFallback()`) and a rate-limited warning so the fallback rate is
  observable, not silent.
- On the Rust side, `KafkaEventPublisher::publish` in
  `rust/data-plane/src/kafka_publisher.rs:78-100` keys every published `CanonicalEvent`
  by `event.canonical_instrument_id`, explicitly documented in its own doc comment as
  "never the provider-specific token" and noting this "preserves consistent
  per-instrument partition routing with the Java publishers, which now key on the
  same canonical ID via `PartitionKeyResolver`." The `"UNMAPPED"` fallback in that
  function is defense-in-depth only — `validation::validate` already rejects any
  event reaching the publisher with `canonical_instrument_id = None`.

**What remains genuinely unresolved (a real, narrower gap than the deferred-todo
framing suggests):** `NormalizedTick` itself (`common.models.NormalizedTick`,
`src/main/java/com/marketdata/common/models/NormalizedTick.java`) still carries only
`instrumentToken` — there is no `canonicalInstrumentId` field on the record. The
canonical id is resolved and attached at the Kafka **publish boundary**
(`EventMetadata`), not persisted on the domain tick model itself, and is therefore not
available to any code that consumes a bare `NormalizedTick` (e.g. candle aggregation,
quality validation, TimescaleDB tick writes) without re-resolving it through
`CanonicalInstrumentIdResolver`/`CanonicalInstrumentMappingService` separately. This
part of `docs\S1_DATA_DICTIONARY.md`'s claim — *"there is no separate
`canonicalInstrumentId` field on this record today"* — is **still accurate** as a
statement about the `NormalizedTick` record's field list. It is **misleading**,
however, if read (as the surrounding mandate-gap framing invites) to mean the system
has no resolved canonical id available at the point ticks are partitioned/published —
that specific claim is superseded by §1.2 above.

---

## 2. Documentation inconsistencies found (quoted, with file names)

### 2.1 Kafka partition key: canonical id vs. provider token — the central contradiction

| # | File | Quoted claim |
|---|---|---|
| 1 | `docs\S1_IMPLEMENTATION_STATUS.md` (Section 4) | *"**NOT DONE / DEFERRED**: Kafka partition key still uses the resolved, validated provider `instrumentToken` rather than a distinct 'canonical instrument id' string field (see Section 10/12.1 below) — a documented, deliberate triage decision, not an oversight."* |
| 2 | `docs\S1_IMPLEMENTATION_STATUS.md` ("Explicitly deferred / out of scope this pass") | *"**Kafka canonical-key change** (mandate Sections 10.2/12.1): provider `instrumentToken` ... remains the Kafka partition key. It is stable and correct for ordering purposes, just not a distinct 'canonical instrument id' string. Deferred in favor of the Rust dedup/canonical fixes..."* |
| 3 | `docs\S1_PHASE_0_BASELINE.md` (ingestion baseline table) | *"Partitioning key `publishing/kafka/KafkaTickEventPublisher.java:49-57` — **IV** — Instrument token (provider token), guarantees per-instrument ordering. This is the item tracked as `p0-kafka-canonical-key` in session todos — **intentionally deferred**, not a defect..."* |
| 4 | `docs\S1_PHASE_0_BASELINE.md` (gap list) | *"Kafka partition key is provider instrument token, not a distinct canonical id ... Intentionally deferred (`p0-kafka-canonical-key`), token is already stable."* |
| 5 | **vs. current source** — `src/main/java/com/marketdata/publishing/kafka/PartitionKeyResolver.java` (class Javadoc) | *"Per the explicit Phase 3 decision ... Single source of truth for Kafka partition-key selection across all Service 1 publishers (Phase 3 mandate: 'use canonical instrument ID as the Kafka partition key ... never partition production events using temporary broker-specific tokens')."* `resolve()` returns `metadata.canonicalInstrumentId()` first, token only as a metered fallback. |
| 6 | **vs. current source** — `rust/data-plane/src/kafka_publisher.rs:78-82` (doc comment) | *"Publishes one canonical event as JSON, keyed by the resolved canonical instrument ID (never the provider-specific token ...), which preserves consistent per-instrument partition routing with the Java publishers, which now key on the same canonical ID via `PartitionKeyResolver`."* |

**Resolution:** Items 1–4 are **stale**. `git log --oneline -- <file>` shows
`docs\S1_IMPLEMENTATION_STATUS.md`, `docs\S1_PHASE_1_MAPPING.md`,
`CanonicalInstrumentIdResolver.java`, and the original `PartitionKeyResolver.java`
were all introduced in the same checkpoint commit
(`33f9258 Checkpoint: Priority 1-2 remediation ...`); `PartitionKeyResolver.java` then
received a follow-up fix (`6db919f D1: provider-qualify PartitionKeyResolver fallback
key...`). The Kafka canonical-key wiring (`CanonicalInstrumentIdResolver` +
`PartitionKeyResolver` + the Rust `kafka_publisher.rs` key change) exists in the same
or a later commit than the status document that still describes it as deferred. In
other words: **the work the status doc and the `p0-kafka-canonical-key` todo describe
as blocked/deferred was subsequently completed, and the status documentation was never
updated to reflect it.** The project todo `p0-kafka-canonical-key` is therefore
**RESOLVED IN CODE, STALE IN DOCS/TODO TRACKING** — not an open architectural
question.

### 2.2 `S1_FINAL_ARCHITECTURE.md`'s self-contradictory "Canonical instrument identity" framing

- `docs\S1_FINAL_ARCHITECTURE.md` §4 header: *"Canonical instrument identity
  (PARTIALLY IMPLEMENTED)"*, body: *"`instrument` package has a canonical instrument
  model, resolver, mapper, and versioned master refresh backed by the Kite
  instrument master (`KiteInstrumentProvider`). Dhan security IDs are mapped to this
  canonical identity via `DhanInstrumentMappingRepository`..."*
- This describes a **different, earlier canonical-identity mechanism** than the one
  in §1 above: a Kite-instrument-master-centric model with a bolted-on Dhan mapping
  table, predating the provider-agnostic `canonical_instruments` +
  `provider_instrument_mappings` design introduced in `V11` and described in
  `docs\S1_PHASE_1_MAPPING.md`. The two are **not the same subsystem** even though
  both are called "canonical instrument identity." `S1_FINAL_ARCHITECTURE.md` was
  never updated after the V11 mapping subsystem was introduced, so it describes a
  superseded design as if it were still the only one.
- Separately, the same document's §6 (Kafka topology) states: *"Canonical-instrument-keyed
  partitioning for ticks"* is **IMPLEMENTED** — which (confusingly) is consistent with
  the *current* state verified in §1.2 above, but for the wrong reason/mechanism (it
  predates the `CanonicalInstrumentIdResolver`/`PartitionKeyResolver` combination and
  likely refers to the older Kite-instrument-master keying, not the V11 canonical id).
  This creates an internal contradiction with the later `S1_IMPLEMENTATION_STATUS.md`
  entries in §2.1 above, which explicitly say the opposite for the *same* capability.

### 2.3 `S1_DATA_DICTIONARY.md` — accurate at the field level, incomplete at the system level

- `docs\S1_DATA_DICTIONARY.md`: *"`instrumentToken` | `long` | Broker (Kite) instrument
  token — **not** the canonical cross-broker instrument ID described in the mandate's
  Part 3-C; there is no separate `canonicalInstrumentId` field on this record today"*
  and *"No canonical cross-broker instrument ID field on the tick/quote/candle models
  — only the Kite-specific `instrumentToken`. This is the most significant gap
  relative to the mandate..."*
- This is **correct as a field-inventory statement** (verified: `NormalizedTick.java`
  has no `canonicalInstrumentId` field) but **incomplete as a system-capability
  statement** — it does not mention that a canonical id is in fact resolved and
  attached to every published tick's `EventMetadata` at the Kafka-publish boundary
  (§1.2), which is the exact capability the "most significant gap" framing implies is
  entirely absent. The document's own scope note ("describes fields that exist in the
  current codebase's canonical models") makes this a narrower, deliberately
  field-level document — it is not technically wrong, but a reader relying on it alone
  would reasonably conclude (incorrectly) that canonical identity plays no role in
  publishing today.

---

## 3. Contract descriptor comparison (PDF spec) — context only, not a merge target

`options_spec_extracted.txt` (Section 1.2, "Contract Descriptor, Strike Price, Expiry
Cycles, Lot Size, and Premium") describes contracts as uniquely identified by a
five-tuple: **(InstrumentType, UnderlyingSymbol, ExpiryDate, StrikePrice, OptionType)**.
This is a separate system's specification document, not the canonical source for this
repository, and is considered here for comparison only.

The repository's actual `CanonicalInstrumentAttributes.identityKey()` (§1.1) uses:
**(exchange, segment, instrumentClass, underlying, expiryDate, strikePrice, optionType,
tradingSymbol)** — an eight-component key.

**Compatibility assessment:** The repo's key is a **strict superset** of the PDF's
five-tuple, not in tension with it:

- `instrumentClass` ⊇ `InstrumentType` (same concept, repo's enum also covers
  INDEX/EQUITY underlying classes the PDF's options-only spec does not need to name).
- `underlying`, `expiryDate`, `strikePrice`, `optionType` map 1:1 to the PDF's
  `UnderlyingSymbol`, `ExpiryDate`, `StrikePrice`, `OptionType`.
- `exchange` and `segment` are **additions** the PDF's single-market (NSE/BSE options)
  spec does not need, but which this repository's multi-provider, multi-exchange
  design requires to disambiguate (e.g. the same `tradingSymbol` could theoretically
  exist on both NSE and BSE segments).
- `tradingSymbol` is an **addition** that guards against two structurally-identical
  contracts (same class/underlying/expiry/strike/option-type) that are nonetheless
  distinct tradable symbols in edge cases (e.g. provider-specific symbol suffixes);
  it is a defensive extra component, not a conflicting one.

**Recommendation (not adopted/merged in this pass):** the PDF's five-tuple is a useful
minimal-sufficiency check — any future schema change to the identity key should verify
the five PDF fields remain present and are not dropped for the sake of simplification.
No action is needed now; the two models are compatible, and the repo's key is more
specific (appropriately, given its broader multi-exchange/multi-provider scope). Do
not collapse the repo's key down to the PDF's five-tuple — doing so would reintroduce
the Kite/NSE-only assumption the V11 design was explicitly built to remove.

---

## 4. Recommendation and migration implications

### 4.1 Recommendation

The V11 `canonical_instruments` / `provider_instrument_mappings` / `mapping_sync_log`
design (§1.1) is **sound and should be retained as-is** — it is deterministic,
idempotent, append-only/versioned, auditable, and already synchronized to the Rust
hot path with a tested fallback protocol. No schema change is recommended for the
identity-generation key itself (see §3).

The **one real refinement worth making**, now that the Kafka-partitioning wiring is
already done (§1.2), is to close the remaining gap `S1_DATA_DICTIONARY.md` correctly
identifies at the field level: add a `canonicalInstrumentId` (nullable `String` or
`UUID`) field directly to `NormalizedTick` (and `CandleBar`, where the same gap
applies), populated once at normalization time rather than re-resolved separately at
every downstream consumer (publishing, persistence, quality validation). This would:

- Make the canonical id visible to **all** downstream consumers of the domain tick
  model, not only the Kafka-publish boundary.
- Remove the need for `MarketDataPublishingServiceImpl` and any other consumer to each
  independently call `CanonicalInstrumentIdResolver` — a single resolution at
  normalization time is simpler to reason about and audit.
- Make the existing fallback behavior (publish with token-keyed partition on a cache
  miss) explicit and inspectable on the domain object itself, rather than implicit in
  `EventMetadata` only.

This is tracked as Deliverable G's finding for roadmap item **F1**/**F2**
(`docs\HISTORICAL_IMPLEMENTATION_ROADMAP.md`).

### 4.2 Migration/compatibility implications of the recommended `NormalizedTick` field

- **Additive, backward-compatible if done correctly.** `NormalizedTick` is a Java
  `record`; adding a new field changes its canonical constructor signature. All
  existing call sites (two overloaded constructors already exist in the current
  file, plus `withoutDepth(...)`) would need a compatible overload added rather than
  an existing one's signature changed, to avoid a large single-session refactor
  across every producer of `NormalizedTick`.
- **Serialization compatibility:** `NormalizedTickSerializer`
  (`src/main/java/com/marketdata/publishing/serializer/NormalizedTickSerializer.java`)
  and `NormalizedTickEnvelope`
  (`src/main/java/com/marketdata/persistence/batch/NormalizedTickEnvelope.java`) would
  need the new field added to their (de)serialization logic; any consumer reading
  previously-serialized/archived ticks without the field must treat its absence as
  `null`/unresolved, not as an error — this is consistent with how `canonicalId` is
  already treated as optional throughout the mapping subsystem (`Optional<String>`
  from `CanonicalInstrumentIdResolver.resolve`).
- **No database migration required** for this specific recommendation: it only
  affects the in-process domain model, not the already-existing `canonical_instruments`/
  `provider_instrument_mappings` tables (V11), which require no change.
- **Rust side unaffected:** the Rust data-plane's `CanonicalEvent` already carries
  `canonical_instrument_id` and already keys Kafka by it (§1.2); this recommendation
  only closes the parity gap on the Java side's domain tick model.
- **Risk if deferred:** none acute — the Kafka-partitioning correctness gap the
  original mandate (Phase 3, `p0-kafka-canonical-key`) was worried about is already
  closed in practice (§1.2). The remaining gap is a code-hygiene/consistency issue
  (resolve-once-vs-resolve-per-consumer), not a correctness or data-loss risk.

### 4.3 Explicit decision

**DECISION:** The V11 canonical identity design (`canonical_instruments` +
`provider_instrument_mappings` + `mapping_sync_log`, deterministic UUID keyed on
`exchange|segment|instrumentClass|underlying|expiry|strike|optionType|tradingSymbol`)
is **CONFIRMED as the system's single canonical contract identity model going
forward.** It is not in conflict with the PDF's five-tuple descriptor (§3); it is a
compatible superset.

The Kafka-partition-key question recorded under `p0-kafka-canonical-key` is
**CLOSED**: canonical instrument id, not the raw provider token, is already the
Kafka partition key on both the Java (`PartitionKeyResolver`, with a metered
token-keyed fallback on cache miss) and Rust (`kafka_publisher.rs`) publishing paths,
as verified directly against source in §1.2. `docs\S1_IMPLEMENTATION_STATUS.md` and
`docs\S1_PHASE_0_BASELINE.md`'s "deferred"/"not done" language for this item is
**STALE** and should be corrected (see action items in
`docs\HISTORICAL_DOCUMENTATION_RECONCILIATION.md`) rather than acted on as a live
open decision.

The only follow-up action recommended is the narrower `NormalizedTick`/`CandleBar`
field addition in §4.1 — a documentation/consistency refinement, not a redesign, and
not blocking on this identity model being otherwise correct.
