//! Instrument mapping — resolves (provider_id, provider_token) -> canonical identity.
//!
//! The REAL source of truth is Java/PostgreSQL (`canonical_instruments` and
//! `provider_instrument_mappings` tables, see
//! `com.marketdata.instrument.canonical`). This module is the Rust-side read
//! replica: a versioned, atomically-swappable snapshot that the Java control
//! plane pushes over the sidecar IPC channel (`MappingSnapshot`/`MappingDelta`
//! control messages, see `rust/sidecar/src/protocol.rs`).
//!
//! Design goals (Phase 1 mandate, Section 4/5):
//!   - No per-tick REST/IPC calls: the hot decode path only ever reads this
//!     in-process table.
//!   - Atomic snapshot replacement: a reader never observes a partially-applied
//!     update. The whole lookup table is built off to the side and swapped in
//!     with a single pointer assignment.
//!   - Read-optimized: `resolve()` takes the read lock only long enough to clone
//!     an `Arc` (an atomic refcount bump), then performs the actual hash lookup
//!     against its own private reference with no lock held at all. This keeps
//!     the hot path free of lock contention even while a writer is rebuilding a
//!     brand new table concurrently.
//!   - Versioned: every snapshot/delta carries an explicit monotonic version
//!     number so Java and Rust can be verified to be looking at the same
//!     generation of the mapping table (see `current_version()`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

pub trait InstrumentMapper: Send + Sync {
    /// Returns the canonical instrument id for a given provider + provider token, or
    /// `None` if no mapping is currently known. Never fabricates an identity.
    fn resolve(&self, provider_id: &str, provider_token: i64) -> Option<String>;
}

/// Status of a single mapping entry as delivered by Java. `Revoked` entries are
/// never retained in the resolvable table — applying a `Revoked` entry removes
/// the corresponding key so it immediately starts resolving to `None` again,
/// rather than silently continuing to resolve to a stale canonical id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MappingEntryStatus {
    Active,
    Revoked,
}

impl Default for MappingEntryStatus {
    fn default() -> Self {
        MappingEntryStatus::Active
    }
}

/// One mapping update as delivered by Java: which provider/token it concerns,
/// what canonical id it should resolve to (ignored when `status` is `Revoked`),
/// and its status.
#[derive(Debug, Clone)]
pub struct MappingUpdate {
    pub provider_id: String,
    pub provider_token: i64,
    pub canonical_instrument_id: String,
    pub status: MappingEntryStatus,
}

/// Error returned when a delta's declared base version does not match the
/// mapper's current version. The caller (sidecar `main.rs`) must respond to
/// Java with a rejection carrying the actual current version so Java can fall
/// back to pushing a full snapshot rather than silently drifting out of sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionMismatch {
    pub expected_base_version: u64,
    pub actual_current_version: u64,
}

/// In-memory mapper, keyed by `(provider_id, provider_token)`.
///
/// Internally the lookup table is `RwLock<Arc<HashMap<...>>>`. The write lock is
/// only ever held for the instant it takes to swap in a new `Arc` — all the
/// (potentially expensive, O(table size)) work of building the replacement
/// `HashMap` happens entirely outside any lock, on a private, as-yet-unshared
/// value. This means a snapshot rebuild of hundreds of thousands of derivative
/// contracts never blocks concurrent readers beyond a single atomic pointer swap.
pub struct InMemoryInstrumentMapper {
    table: RwLock<Arc<HashMap<(String, i64), String>>>,
    version: AtomicU64,
}

impl Default for InMemoryInstrumentMapper {
    fn default() -> Self {
        Self {
            table: RwLock::new(Arc::new(HashMap::new())),
            version: AtomicU64::new(0),
        }
    }
}

impl InMemoryInstrumentMapper {
    pub fn new() -> Self {
        Self::default()
    }

    /// The mapping-table generation currently visible to readers. Java pushes
    /// this same number alongside each snapshot/delta so the two sides can be
    /// verified to agree on which generation is live.
    pub fn current_version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    pub fn len(&self) -> usize {
        self.table.read().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Simple single-entry upsert that does not participate in the version
    /// protocol. Kept for callers (tests, ad-hoc tooling) that only need "make
    /// this one token resolve", not full snapshot/delta semantics. Production
    /// Java code should use `replace_snapshot`/`apply_delta` instead, which are
    /// the only two paths that advance `current_version()`.
    pub fn upsert(&self, provider_id: &str, provider_token: i64, canonical_instrument_id: &str) {
        let mut guard = self.table.write().unwrap();
        let mut new_map = HashMap::clone(&guard);
        new_map.insert((provider_id.to_string(), provider_token), canonical_instrument_id.to_string());
        *guard = Arc::new(new_map);
    }

    /// Atomically replaces the ENTIRE lookup table with `entries` and advances
    /// `current_version()` to `new_version`, unconditionally. This is the
    /// "initial full mapping snapshot" / "restart recovery" path: it is always
    /// safe to call regardless of the mapper's current state, because it does
    /// not depend on (or need to match) any prior version.
    ///
    /// `Revoked` entries in a full snapshot are simply omitted from the
    /// resulting table (a full snapshot only ever describes the complete set of
    /// currently-active mappings; revocations only matter for deltas).
    pub fn replace_snapshot(&self, new_version: u64, entries: &[MappingUpdate]) {
        let mut new_map = HashMap::with_capacity(entries.len());
        for e in entries {
            if e.status == MappingEntryStatus::Active {
                new_map.insert((e.provider_id.clone(), e.provider_token), e.canonical_instrument_id.clone());
            }
        }
        let arc = Arc::new(new_map);
        {
            let mut guard = self.table.write().unwrap();
            *guard = arc;
        }
        self.version.store(new_version, Ordering::Release);
    }

    /// Applies an incremental update on top of the mapper's current state, but
    /// only if the mapper is currently at exactly `base_version` — this is the
    /// "no partially loaded / no silently drifted state" guarantee: a delta
    /// computed against generation N must never be applied against generation
    /// N-1 or N+1 of the table, since it may omit entries that changed in
    /// between. On a mismatch, nothing is mutated and the caller learns the
    /// actual current version so it can fall back to a full snapshot.
    pub fn apply_delta(&self, base_version: u64, new_version: u64, entries: &[MappingUpdate]) -> Result<u64, VersionMismatch> {
        let mut guard = self.table.write().unwrap();
        let current = self.version.load(Ordering::Acquire);
        if current != base_version {
            return Err(VersionMismatch { expected_base_version: base_version, actual_current_version: current });
        }
        let mut new_map = HashMap::clone(&guard);
        for e in entries {
            let key = (e.provider_id.clone(), e.provider_token);
            match e.status {
                MappingEntryStatus::Active => {
                    new_map.insert(key, e.canonical_instrument_id.clone());
                }
                MappingEntryStatus::Revoked => {
                    new_map.remove(&key);
                }
            }
        }
        *guard = Arc::new(new_map);
        self.version.store(new_version, Ordering::Release);
        Ok(new_version)
    }
}

impl InstrumentMapper for InMemoryInstrumentMapper {
    fn resolve(&self, provider_id: &str, provider_token: i64) -> Option<String> {
        // Hot path: clone the Arc (atomic refcount increment) and release the
        // RwLock immediately. The hash lookup itself happens with zero locks
        // held, so a concurrent writer rebuilding a whole new table can never
        // block or be blocked by readers here.
        let snapshot: Arc<HashMap<(String, i64), String>> = { self.table.read().unwrap().clone() };
        snapshot.get(&(provider_id.to_string(), provider_token)).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn active(provider: &str, token: i64, canonical: &str) -> MappingUpdate {
        MappingUpdate {
            provider_id: provider.to_string(),
            provider_token: token,
            canonical_instrument_id: canonical.to_string(),
            status: MappingEntryStatus::Active,
        }
    }

    fn revoked(provider: &str, token: i64) -> MappingUpdate {
        MappingUpdate {
            provider_id: provider.to_string(),
            provider_token: token,
            canonical_instrument_id: String::new(),
            status: MappingEntryStatus::Revoked,
        }
    }

    #[test]
    fn unmapped_token_resolves_to_none_not_fabricated() {
        let mapper = InMemoryInstrumentMapper::new();
        assert_eq!(mapper.resolve("kite", 999), None);
    }

    #[test]
    fn mapped_token_resolves_to_canonical_id() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.upsert("kite", 256265, "NSE:NIFTY50-INDEX");
        assert_eq!(
            mapper.resolve("kite", 256265),
            Some("NSE:NIFTY50-INDEX".to_string())
        );
    }

    #[test]
    fn same_token_different_provider_is_not_confused() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.upsert("kite", 100, "NSE:A");
        mapper.upsert("dhan", 100, "NSE:B");
        assert_eq!(mapper.resolve("kite", 100), Some("NSE:A".to_string()));
        assert_eq!(mapper.resolve("dhan", 100), Some("NSE:B".to_string()));
    }

    #[test]
    fn multiple_providers_resolve_to_same_canonical_instrument() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.replace_snapshot(
            1,
            &[
                active("kite", 256265, "CANON-NIFTY50"),
                active("dhan", 13, "CANON-NIFTY50"),
                active("angel_one", 99926000, "CANON-NIFTY50"),
            ],
        );
        assert_eq!(mapper.resolve("kite", 256265), Some("CANON-NIFTY50".to_string()));
        assert_eq!(mapper.resolve("dhan", 13), Some("CANON-NIFTY50".to_string()));
        assert_eq!(mapper.resolve("angel_one", 99926000), Some("CANON-NIFTY50".to_string()));
        assert_eq!(mapper.current_version(), 1);
    }

    #[test]
    fn full_snapshot_is_versioned_and_atomic() {
        let mapper = InMemoryInstrumentMapper::new();
        assert_eq!(mapper.current_version(), 0);
        mapper.replace_snapshot(5, &[active("kite", 1, "A")]);
        assert_eq!(mapper.current_version(), 5);
        assert_eq!(mapper.resolve("kite", 1), Some("A".to_string()));
        // A later snapshot completely replaces the table: an entry present only
        // in the old generation must disappear, proving this is a true
        // replacement and not a merge.
        mapper.replace_snapshot(6, &[active("kite", 2, "B")]);
        assert_eq!(mapper.current_version(), 6);
        assert_eq!(mapper.resolve("kite", 1), None);
        assert_eq!(mapper.resolve("kite", 2), Some("B".to_string()));
    }

    #[test]
    fn delta_applies_on_top_of_matching_base_version() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.replace_snapshot(1, &[active("kite", 1, "A")]);
        let result = mapper.apply_delta(1, 2, &[active("kite", 2, "B")]);
        assert_eq!(result, Ok(2));
        assert_eq!(mapper.current_version(), 2);
        // Prior entries survive a delta (unlike a full snapshot replace).
        assert_eq!(mapper.resolve("kite", 1), Some("A".to_string()));
        assert_eq!(mapper.resolve("kite", 2), Some("B".to_string()));
    }

    #[test]
    fn delta_revocation_removes_entry_without_waiting_for_a_full_resnapshot() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.replace_snapshot(1, &[active("kite", 1, "A")]);
        let result = mapper.apply_delta(1, 2, &[revoked("kite", 1)]);
        assert_eq!(result, Ok(2));
        assert_eq!(mapper.resolve("kite", 1), None);
    }

    #[test]
    fn delta_against_wrong_base_version_is_rejected_and_leaves_table_untouched() {
        let mapper = InMemoryInstrumentMapper::new();
        mapper.replace_snapshot(5, &[active("kite", 1, "A")]);
        let result = mapper.apply_delta(4, 6, &[active("kite", 1, "Z")]);
        assert_eq!(result, Err(VersionMismatch { expected_base_version: 4, actual_current_version: 5 }));
        // Rejected delta must not mutate anything: version and data unchanged.
        assert_eq!(mapper.current_version(), 5);
        assert_eq!(mapper.resolve("kite", 1), Some("A".to_string()));
    }

    #[test]
    fn restart_recovery_via_full_snapshot_reproduces_prior_state() {
        // Simulates a sidecar process restart: the mapper starts empty, and a
        // single full-snapshot push (as Java would issue right after a fresh
        // handshake) must fully reproduce whatever mapping state existed before
        // the restart, with no dependency on any delta history.
        let pre_restart_entries = vec![
            active("kite", 256265, "CANON-NIFTY50"),
            active("kite", 260105, "CANON-BANKNIFTY"),
            active("dhan", 13, "CANON-NIFTY50"),
        ];
        let fresh_mapper = InMemoryInstrumentMapper::new();
        assert_eq!(fresh_mapper.resolve("kite", 256265), None, "freshly started mapper must not fabricate mappings");
        fresh_mapper.replace_snapshot(42, &pre_restart_entries);
        assert_eq!(fresh_mapper.current_version(), 42);
        assert_eq!(fresh_mapper.resolve("kite", 256265), Some("CANON-NIFTY50".to_string()));
        assert_eq!(fresh_mapper.resolve("kite", 260105), Some("CANON-BANKNIFTY".to_string()));
        assert_eq!(fresh_mapper.resolve("dhan", 13), Some("CANON-NIFTY50".to_string()));
    }

    #[test]
    fn concurrent_reads_during_a_snapshot_rebuild_never_see_a_partial_table() {
        use std::sync::Arc as StdArc;
        use std::thread;

        let mapper = StdArc::new(InMemoryInstrumentMapper::new());
        mapper.replace_snapshot(1, &[active("kite", 1, "GEN1")]);

        let reader_mapper = StdArc::clone(&mapper);
        let reader = thread::spawn(move || {
            let mut observed_values = std::collections::HashSet::new();
            for _ in 0..50_000 {
                // Each individual `resolve()` call reads a single, fully-formed
                // Arc<HashMap> snapshot (the Arc clone happens under the lock, the
                // lookup happens on that private reference afterwards) — so the
                // value returned can only ever be a value that was genuinely
                // present in some complete generation of the table, never a
                // half-written mix of old and new state. (`current_version()` is
                // a separate atomic with no ordering relationship to a given
                // `resolve()` call, so the two must not be compared against each
                // other here — that would be testing an unrelated TOCTOU race,
                // not table-partiality.)
                let value = reader_mapper.resolve("kite", 1);
                match value.as_deref() {
                    Some("GEN1") | Some("GEN2") | None => {}
                    other => panic!("unexpected value {other:?} — proves a partially-applied table was observed"),
                }
                observed_values.insert(value);
            }
            observed_values
        });

        let writer_mapper = StdArc::clone(&mapper);
        let writer = thread::spawn(move || {
            writer_mapper.replace_snapshot(2, &[active("kite", 1, "GEN2")]);
        });

        writer.join().unwrap();
        let _ = reader.join().unwrap();
        // After the writer has completed, the table must be fully (not partially)
        // on the new generation.
        assert_eq!(mapper.current_version(), 2);
        assert_eq!(mapper.resolve("kite", 1), Some("GEN2".to_string()));
    }

    #[test]
    fn concurrent_delta_writers_against_the_same_base_version_only_one_wins() {
        // Two threads race to apply a delta against the same base version; only
        // one may succeed (the other must observe a version mismatch), proving
        // apply_delta is race-free under concurrent writers.
        use std::sync::Arc as StdArc;
        use std::thread;

        let mapper = StdArc::new(InMemoryInstrumentMapper::new());
        mapper.replace_snapshot(1, &[active("kite", 1, "A")]);

        let m1 = StdArc::clone(&mapper);
        let t1 = thread::spawn(move || m1.apply_delta(1, 2, &[active("kite", 2, "B")]));
        let m2 = StdArc::clone(&mapper);
        let t2 = thread::spawn(move || m2.apply_delta(1, 2, &[active("kite", 3, "C")]));

        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();
        let successes = [&r1, &r2].iter().filter(|r| r.is_ok()).count();
        assert_eq!(successes, 1, "exactly one of two racing deltas against the same base version must succeed");
        assert_eq!(mapper.current_version(), 2);
    }
}
