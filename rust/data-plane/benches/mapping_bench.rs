//! Minimal std-only lookup-throughput measurement for `InMemoryInstrumentMapper`
//! (no criterion dependency, mirroring `kite-decoder/benches/decode_bench.rs`'s
//! approach for the same reason: avoid any network/crates.io requirement for a
//! benchmark that only needs to produce a directional engineering signal).
//!
//! Phase 1 mandate Section 5: "Benchmark mapping lookup independently... Do not
//! optimize without measurements." This measures the hot-path `resolve()` call in
//! isolation, at a realistic table size (tens of thousands of instruments across
//! three providers), under both single-threaded and concurrent-reader-during-write
//! conditions so the cost of the `RwLock<Arc<HashMap>>` read-side (an atomic
//! refcount bump plus a lock acquire/release) is visible on its own, decoupled
//! from decode/normalize/validate/publish costs measured elsewhere.

use data_plane::mapping::{InMemoryInstrumentMapper, InstrumentMapper, MappingEntryStatus, MappingUpdate};
use std::sync::Arc;
use std::time::Instant;

const PROVIDERS: [&str; 3] = ["kite", "dhan", "angel_one"];
const INSTRUMENTS_PER_PROVIDER: i64 = 50_000; // realistic equity+derivative universe size
const LOOKUPS: u64 = 5_000_000;

fn build_snapshot_entries() -> Vec<MappingUpdate> {
    let mut entries = Vec::with_capacity(PROVIDERS.len() * INSTRUMENTS_PER_PROVIDER as usize);
    for provider in PROVIDERS {
        for token in 0..INSTRUMENTS_PER_PROVIDER {
            entries.push(MappingUpdate {
                provider_id: provider.to_string(),
                provider_token: token,
                canonical_instrument_id: format!("CANON-{provider}-{token}"),
                status: MappingEntryStatus::Active,
            });
        }
    }
    entries
}

fn single_threaded_lookup_bench(mapper: &InMemoryInstrumentMapper) {
    let start = Instant::now();
    let mut hits: u64 = 0;
    for i in 0..LOOKUPS {
        let provider = PROVIDERS[(i as usize) % PROVIDERS.len()];
        let token = (i as i64) % INSTRUMENTS_PER_PROVIDER;
        if std::hint::black_box(mapper.resolve(provider, token)).is_some() {
            hits += 1;
        }
    }
    let elapsed = start.elapsed();
    let ns_per_lookup = elapsed.as_nanos() as f64 / LOOKUPS as f64;
    let lookups_per_sec = LOOKUPS as f64 / elapsed.as_secs_f64();

    println!("single-threaded resolve() throughput (table size = {})", mapper.len());
    println!("  lookups                : {LOOKUPS}");
    println!("  hits                   : {hits}");
    println!("  wall time              : {:.3} s", elapsed.as_secs_f64());
    println!("  throughput             : {:.0} lookups/sec", lookups_per_sec);
    println!("  mean latency/lookup    : {:.1} ns", ns_per_lookup);
}

fn concurrent_reader_during_writer_bench(mapper: Arc<InMemoryInstrumentMapper>) {
    const READER_LOOKUPS: u64 = 2_000_000;
    const READER_THREADS: usize = 4;

    let start = Instant::now();
    let readers: Vec<_> = (0..READER_THREADS)
        .map(|t| {
            let m = Arc::clone(&mapper);
            std::thread::spawn(move || {
                let mut hits: u64 = 0;
                for i in 0..READER_LOOKUPS {
                    let provider = PROVIDERS[((i as usize) + t) % PROVIDERS.len()];
                    let token = (i as i64) % INSTRUMENTS_PER_PROVIDER;
                    if std::hint::black_box(m.resolve(provider, token)).is_some() {
                        hits += 1;
                    }
                }
                hits
            })
        })
        .collect();

    // Writer concurrently rebuilds the whole snapshot several times while readers
    // are hammering resolve() — this is the scenario the Arc-swap design exists for.
    let writer_mapper = Arc::clone(&mapper);
    let writer = std::thread::spawn(move || {
        let entries = build_snapshot_entries();
        for version in 2..6u64 {
            writer_mapper.replace_snapshot(version, &entries);
        }
    });

    let total_hits: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
    writer.join().unwrap();
    let elapsed = start.elapsed();
    let total_lookups = READER_LOOKUPS * READER_THREADS as u64;
    let lookups_per_sec = total_lookups as f64 / elapsed.as_secs_f64();

    println!();
    println!("concurrent readers ({READER_THREADS} threads) during snapshot rebuilds");
    println!("  total lookups          : {total_lookups}");
    println!("  total hits             : {total_hits}");
    println!("  wall time              : {:.3} s", elapsed.as_secs_f64());
    println!("  aggregate throughput   : {:.0} lookups/sec", lookups_per_sec);
}

fn main() {
    println!("data-plane mapping lookup benchmark (std::time only, single-process)");
    println!("Treat these numbers as directional only: a basic engineering signal on");
    println!("one machine in one session, not a statistically rigorous benchmark.");
    println!();

    let mapper = InMemoryInstrumentMapper::new();
    mapper.replace_snapshot(1, &build_snapshot_entries());
    single_threaded_lookup_bench(&mapper);

    let shared = Arc::new(mapper);
    concurrent_reader_during_writer_bench(shared);
}
