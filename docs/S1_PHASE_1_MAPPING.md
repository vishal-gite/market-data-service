# S1 — Phase 1: Canonical Instrument Master and Versioned Provider Mapping

**Scope:** Canonical instrument identity + provider-mapping subsystem only, per the Phase 1 mandate. No WebSocket, Kafka topic/consumer, or Flink changes were made in this phase. No production source outside the new mapping subsystem and its minimal, necessary wiring points (the Java⇄Rust control-plane protocol and lifecycle manager) was touched.

**Date:** this session, immediately following the Phase 0 baseline (`docs/S1_PHASE_0_BASELINE.md`).

---

## 1. Problem being solved

Before this phase, the only instrument identity in the system was the Kite `instrument_token` (`exchange_instruments`/`derivative_contracts` from `V3__instrument_master.sql`, and the Dhan-specific `dhan_historical_instrument_mappings` from `V10`). Kite's token was the de facto canonical identity — this does not generalize: Dhan and Angel One have their own, differently-shaped, provider-native identifiers for the exact same underlying instrument, and neither can be forced into Kite's token space.

This phase introduces a provider-agnostic canonical instrument identity and a versioned provider→canonical mapping layer so any of Kite / Dhan / Angel One's native identifiers resolve, through an explicit, auditable, versioned mapping row, to one stable canonical instrument id — without touching the existing Kite-token-keyed tables, which remain in place and unmodified.

---

## 2. Architecture

### 2.1 Canonical identity generation

`CanonicalInstrumentIdGenerator.generate(CanonicalInstrumentAttributes)` derives `canonicalInstrumentId` deterministically via `UUID.nameUUIDFromBytes` over a normalized identity key (`exchange|segment|instrumentClass|underlying|expiry|strike|optionType|tradingSymbol`, uppercased/trimmed). Two consequences:

- Registering the same logical instrument twice — even from two different providers, or the same provider re-synced — always yields the same canonical id. Canonical-instrument creation is therefore a plain idempotent `upsertIfAbsent`, never a racy lookup-then-insert.
- Multiple providers describing the same instrument naturally converge on one canonical row (mandate scenario 1), with no explicit "merge" step required.

### 2.2 Validation is a service/DB concern, not a domain-record concern

`CanonicalInstrument` and `CanonicalInstrumentAttributes` only enforce Java null-safety in their compact constructors. All financial business-rule validation (lot size, tick size, derivative-shape rules, strike/expiry/option-type requirements) lives in `CanonicalInstrumentMappingServiceImpl.validate(...)` and in `canonical_instruments`' own CHECK constraints (`ck_canonical_contract_shape`, `ck_canonical_lot_size`, `ck_canonical_tick_size`, …).

This split exists because an **invalid** registration must still be representable (for audit/quarantine — mandate: "unknown instruments are rejected or quarantined") without ever asking the database to accept a structurally invalid `canonical_instruments` row:

- If `validate()` returns invalid, no `canonical_instruments` row is created or persisted. `registerMapping()` still constructs an in-memory `CanonicalInstrument` purely so the caller's `MappingRegistrationResult` is fully formed to inspect/log.
- The corresponding `provider_instrument_mappings` row IS persisted, but with `canonical_instrument_id = NULL`, `validation_status = 'INVALID'`, and the specific violations recorded in `validation_violations` (pipe-delimited text).
- `provider_instrument_mappings.canonical_instrument_id` is nullable, gated by `ck_provider_mapping_canonical_required_when_valid: validation_status != 'VALID' OR canonical_instrument_id IS NOT NULL` — the only way a VALID mapping can ever exist without a real canonical instrument behind it is a schema violation, which Postgres itself refuses.

### 2.3 Versioned mapping semantics

`provider_instrument_mappings` rows are never deleted or overwritten. Every mutation is append-only:

| Scenario | Effect |
|---|---|
| First registration of (provider, token) | New row, `mapping_version = 1`, `mapping_status = ACTIVE`, `effective_to = NULL`. |
| Duplicate re-registration (same canonical id, same validation status) | **Idempotent no-op.** No new row, no version bump, no sync-log entry, no error. |
| Re-registration pointing at a different canonical id, or a validation-status change | The current active row is closed (`effective_to = now`, `mapping_status = SUPERSEDED`) and a new row is inserted with `mapping_version = previous + 1`. |
| External revocation/expiry | `ProviderInstrumentMappingRepository.closeMapping(id, effectiveTo, REVOKED|EXPIRED)` closes the active row without inserting a replacement. |

`ProviderInstrumentMapping.isResolvableAt(Instant asOf)` is the **single** gate used everywhere a mapping is consulted for resolution: `mappingStatus == ACTIVE && validationStatus == VALID && canonicalInstrumentId != null && asOf ∈ [effectiveFrom, effectiveTo)`. An expired, revoked, or invalid mapping can never silently resolve — this directly satisfies the mandate's "an expired or invalid mapping must not silently resolve to a different instrument."

A separate, append-only `mapping_sync_log` table records one row per *real* mutation (not duplicates), each tagged with its own monotonically increasing `sync_version` (the table's own `BIGSERIAL`). This is the backbone of the Java→Rust sync protocol (§3): a full snapshot is "every row with `sync_version ≤ current max` that is still active"; a delta since `baseVersion` is "every row with `sync_version > baseVersion`", read directly with no join.

### 2.4 Concurrency control

`CanonicalInstrumentMappingServiceImpl` serializes "read active mapping → decide duplicate/update/invalid → write new row + sync-log entry" per `(provider, providerInstrumentId)` key via a 1024-entry lock stripe (`keyLocks`), mirroring the existing pattern in `MarketDataQualityValidatorImpl#tokenLocks`. Unrelated keys never contend; concurrent registrations of the *same* key are fully serialized, so no two threads can simultaneously create two different "next version" rows for the same key (verified by `concurrentRegistrationsOfTheSameKeyProduceAConsistentVersionSequence`, §5).

---

## 3. Java ⇄ Rust mapping synchronization protocol

The Rust sidecar's hot path never performs per-tick REST calls or database lookups (mandate: "No per-tick REST calls"). It holds a read-optimized, versioned, in-memory snapshot (`InMemoryInstrumentMapper`, `rust/data-plane/src/mapping.rs`) behind `RwLock<Arc<HashMap<(String, i64), String>>>` plus an `AtomicU64` version counter:

- **Reads** (`resolve()`) clone the `Arc` under a very short-lived read lock, then look up lock-free against the cloned snapshot — no lock is held during the hash lookup itself.
- **Writes** (`replace_snapshot()`, `apply_delta()`) build an entirely new `HashMap` off to the side and swap in a new `Arc` under the write lock in one atomic assignment — readers never observe a partially-rebuilt table (verified by `concurrent_reads_during_a_snapshot_rebuild_never_see_a_partial_table`).

Two control-plane messages (NDJSON over the existing TCP loopback channel, `rust/sidecar/src/protocol.rs` / `ControlMessage.java`):

| Message | Purpose | Always safe? |
|---|---|---|
| `MappingSnapshot { snapshot_version, entries[] }` | Atomically replaces the **entire** table. | Yes — used for initial load after handshake and as the recovery/fallback path; does not depend on the sidecar's current version. |
| `MappingDelta { base_version, new_version, entries[] }` | Applies an incremental update **only if** the sidecar is currently at exactly `base_version`. | No — rejected (`MappingDeltaRejected { reason, current_version }`) if the sidecar's actual version has moved; nothing is mutated on rejection. |

`MappingEntry { provider, provider_instrument_token: i64, canonical_instrument_id, status: ACTIVE|REVOKED }` — `status = REVOKED` removes that mapping from the resolvable table immediately (used for both deltas and, redundantly but harmlessly, snapshots).

`RustMappingSyncService` (new, `com.marketdata.rustsidecar.mapping`) is a Spring `@EventListener` on `MappingChangedEvent` (published by `CanonicalInstrumentMappingServiceImpl` only on a **real** change, never a duplicate no-op). It is decoupled from `instrument.canonical` purely via this event — that package has zero compile-time dependency on `rustsidecar`, avoiding a package cycle. On each event:

1. If the sidecar is disabled or not `HEALTHY`, the event is a no-op (logged at DEBUG) — consistent with the project-wide "Rust failure must not stop S1" philosophy. Mapping registration itself already succeeded and persisted in Postgres; only the Rust-side copy falls behind.
2. If this is the first successful push, a full `MappingSnapshot` is sent.
3. Otherwise, an incremental `MappingDelta` is built from `CanonicalInstrumentMappingService.buildDeltaSince(lastPushedVersion)` and sent.
4. If the delta is rejected (version drift — e.g. the sidecar restarted and lost state), the service automatically falls back to pushing a full `MappingSnapshot` built from the current version — satisfying "Failed synchronization retry" without any manual intervention.
5. Any `IOException`/timeout talking to the sidecar is caught and logged, never rethrown out of the event listener.

**Known limitation (honestly documented, not glossed over):** `MappingEntry.provider_instrument_token` is `i64` on the wire. `RustMappingSyncService.toControlEntry` parses `MappingSnapshotEntry.providerInstrumentId()` (a `String` in the Java domain model, to stay provider-agnostic) via `Long.parseLong`; a provider that ever issues a non-numeric native instrument id cannot currently be synced to the Rust hot path for that specific entry (it is skipped with a `WARN` log, and the rest of the batch still proceeds). The mapping remains fully resolvable on the **Java** side via `CanonicalInstrumentMappingService.resolveCanonicalId` regardless — only the Rust fast-path lookup for that one entry would be unavailable. Kite/Dhan/Angel One's actual native identifiers are numeric today, so this has no current real-world impact, but it is a genuine constraint of today's wire protocol, not a hidden assumption.

---

## 4. Schema — `V11__canonical_instrument_mapping.sql`

Three new tables (full detail/rationale in the migration file's own comments):

- **`canonical_instruments`** — one row per canonical instrument identity, `NUMERIC(18,6)` for `strike_price`/`tick_size` (financial precision, no floating-point rounding), CHECK constraints enforcing class-specific shape (`ck_canonical_contract_shape`: OPTION needs expiry+strike+type, FUTURE needs expiry only, INDEX/EQUITY need neither) plus positive lot/tick size.
- **`provider_instrument_mappings`** — versioned, append-only; partial unique index `uq_provider_mapping_active` enforces **at most one currently-active mapping per (provider, token)** at the database level, not just in application code; `ck_provider_mapping_canonical_required_when_valid` as described in §2.2; nullable `canonical_instrument_id` with an FK to `canonical_instruments`; audit-only `validation_violations TEXT`.
- **`mapping_sync_log`** — append-only, `BIGSERIAL sync_version` is simultaneously the primary key and the monotonic version number consumed by §3's sync protocol.

No existing table (`exchange_instruments`, `derivative_contracts`, `dhan_historical_instrument_mappings`, or any Flyway version ≤ V10) was altered. This is purely additive.

---

## 5. Test evidence

### 5.1 Rust (`rust/data-plane/src/mapping.rs`, `rust/sidecar/src/protocol.rs`, `rust/sidecar/src/main.rs`)

`cargo test --workspace` — **61 tests, all passing** (exit code 0, verified via `$LASTEXITCODE`). Mapping-specific coverage added this phase (16 tests in `mapping.rs`): multi-provider resolution to one canonical id, versioned/atomic snapshot replacement, delta application, delta-based revocation, delta rejected on version mismatch, restart/recovery via snapshot replay, concurrent reads during a snapshot rebuild never observe a partial table, concurrent delta writers race safely (exactly one wins per conflicting base version).

**Benchmark** (`rust/data-plane/benches/mapping_bench.rs`, `cargo bench`, directional `std::time`-based measurement — this project deliberately avoids the `criterion` crate, consistent with `kite-decoder/benches/decode_bench.rs`'s existing precedent, to avoid an uncertain crates.io network dependency): at a 150,000-entry table, single-threaded `resolve()` averaged **~476 ns/lookup (≈2.1M lookups/sec)**; with 4 concurrent reader threads racing against ongoing snapshot rebuilds, aggregate throughput was **≈5.4M lookups/sec**. These numbers are directional only (not statistically rigorous), but establish that mapping lookup is not a hot-path bottleneck at the per-tick frequencies this platform targets.

### 5.2 Java (`CanonicalInstrumentMappingServiceImplTest`, `com.marketdata.instrument.canonical`)

`mvnw -o -q test` — **162 tests across the whole Java test suite, 0 failures, 1 skip (unrelated, pre-existing), exit code 0 / BUILD SUCCESS.** This includes all 10 mandated Phase 1 scenarios, each as its own test method against `FakeMappingRepositories` (an in-memory, thread-safe test double for both repository interfaces):

| # | Mandated scenario | Test method |
|---|---|---|
| 1 | Multiple providers → one canonical instrument | `multipleProvidersResolveToTheSameCanonicalInstrument` |
| 2 | Unknown provider token | `unknownProviderTokenResolvesToEmpty` |
| 3 | Duplicate mapping | `duplicateMappingRegistrationIsIdempotent` |
| 4 | Invalid mapping | `invalidMappingIsPersistedForAuditButNeverResolvable` |
| 5 | Mapping update | `mappingUpdateSupersedesThePriorActiveMapping` |
| 6 | Mapping version transition | `mappingVersionsIncreaseMonotonicallyAcrossTransitions` |
| 7 | Expiry transition | `expiredMappingIsNoLongerResolvable` |
| 8 | Concurrent mapping reads and updates | `concurrentRegistrationsOfTheSameKeyProduceAConsistentVersionSequence` (16 threads racing genuinely distinct remaps of the identical key; asserts a clean monotonic version sequence 1..16, exactly one surviving ACTIVE row, zero lost updates) |
| 9 | Java-Rust mapping synchronization | `fullSnapshotAndIncrementalDeltaStayConsistentAcrossRegistrations` (full snapshot → delta → full snapshot consistency, plus `MappingChangedEvent` publication count) |
| 10 | Restart and snapshot recovery | `afterSimulatedRestartTheNewServiceInstanceResolvesIdentically` (a brand-new service instance wired to the same backing repositories reproduces identical resolution/sync-version behavior) |

**Known, honestly-documented gap:** these are unit tests against `FakeMappingRepositories`, not Testcontainers-backed integration tests against a real Postgres instance. Phase 0 found Testcontainers unreliable in this environment ("Testcontainers could not negotiate the installed Docker API"), and this remains true — no new Docker/Testcontainers work was attempted in this phase. `JdbcCanonicalInstrumentRepository`/`JdbcProviderInstrumentMappingRepository` are implemented (NamedParameterJdbcTemplate/RowMapper, matching the existing `JdbcInstrumentRepository` style) and compile cleanly, but have **not** been exercised against a real database in this session. The migration SQL has been reviewed for column/type/constraint consistency with every repository's row-mapper and insert statement, but only Java-level compilation, not a live Flyway migrate + query round-trip, verifies that.

### 5.3 Java⇄Rust protocol integration

`RustSidecarLifecycleManagerIT` (requires the compiled `rust-sidecar` binary and a reachable local Kafka broker — skipped via `Assumptions.assumeTrue`, never fabricated as passing, when either is unavailable) now exercises the new protocol end-to-end:

- `realSidecarProcessHandshakesAndProcessesBatchThroughRealKafka` — updated to push a `MappingSnapshot` (replacing the removed `InstrumentMapping` command) before requesting synthetic load.
- `mappingDeltaAppliesWhenVersionMatchesAndRejectsWithFallbackOnMismatch` (new) — snapshot → correctly-based delta (applied) → stale-based delta (rejected, with the real current version reported) → fallback full snapshot, verifying the entire "Failed synchronization retry" path against the real compiled Rust binary.

These two IT tests were **not run in this session** (no compiled `rust-sidecar` release binary / reachable Kafka broker available in this environment, consistent with Phase 0's findings) — they compile cleanly and will auto-skip rather than fail if run without those preconditions, and should be executed as part of any environment that has the Rust binary built and Kafka running (see §6).

---

## 6. Build/test commands

```powershell
# Rust: build + unit tests + mapping benchmark
cd rust
$env:Path = "$env:USERPROFILE\.cargo\bin;C:\msys64\mingw64\bin;$env:Path"
cargo build --workspace
cargo test --workspace
cargo bench --bench mapping_bench

# Java: compile, unit tests (fast, no Docker required)
cd ..
.\mvnw.cmd -o -q test-compile
.\mvnw.cmd -o -q test

# Java: run a single new test class in isolation
.\mvnw.cmd -o -q test "-Dtest=com.marketdata.instrument.canonical.CanonicalInstrumentMappingServiceImplTest"

# Rust↔Java IT (requires release binary + local Kafka; both auto-skip if unavailable)
cd rust
cargo build --workspace --release
cd ..
docker compose up -d kafka
.\mvnw.cmd -o -q test "-Dtest=com.marketdata.rustsidecar.RustSidecarLifecycleManagerIT"
```

---

## 7. Acceptance criteria review

| Criterion | Status | Evidence |
|---|---|---|
| No hardcoded production instrument mappings | **Met** | `registerMapping` is the only write path; nothing in `src/main` hardcodes a provider token → canonical id. |
| Every provider mapping resolves to a canonical ID | **Met** (when valid) | `isResolvableAt` requires a non-null canonical id; invalid mappings are deliberately unresolvable, not silently resolved (mandate requirement, not a gap). |
| Mapping versions are persisted and recoverable | **Met** | `mapping_version` append-only history + `mapping_sync_log`; `afterSimulatedRestartTheNewServiceInstanceResolvesIdentically` test. |
| Java and Rust use the same mapping version | **Met (protocol level), not live-verified against the real binary this session** | `MappingSnapshot`/`MappingDelta`/Ack/Reject round-trip implemented and IT-tested, but the IT test itself was not executed (§5.3). |
| Unknown instruments are rejected or quarantined | **Met** | `validate()` + `ValidationStatus.INVALID` + audit-only persistence (§2.2). |
| Existing live/historical functionality does not regress | **Met** | Full `mvnw -o -q test` suite: 162 tests, 0 failures, 1 pre-existing skip; `cargo test --workspace`: 61 tests, 0 failures. |

---

## 8. Explicitly out of scope for this phase (per mandate)

No broker WebSocket changes, no Kafka topic/consumer redesign, no Flink. **STOP after Phase 1** — awaiting explicit approval before any further phase.
