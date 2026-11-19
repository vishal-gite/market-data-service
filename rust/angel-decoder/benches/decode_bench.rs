//! Minimal std-only throughput measurement (no criterion dependency, mirroring
//! kite-decoder's and dhan-decoder's benches). Directional engineering signal only,
//! not a rigorous benchmark.

use std::time::Instant;

/// Snap Quote packet (379 bytes) built from the documented layout.
fn snap_quote_packet(token: u32) -> Vec<u8> {
    let mut v = Vec::with_capacity(379);
    v.push(3);
    v.push(2);
    let mut field = [0u8; 25];
    let text = token.to_string();
    field[..text.len()].copy_from_slice(text.as_bytes());
    v.extend_from_slice(&field);
    for x in [1i64, 1_767_000_000_000, 2_451_035, 25, 2_448_020, 9_876_543] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.extend_from_slice(&111_000f64.to_le_bytes());
    v.extend_from_slice(&222_000f64.to_le_bytes());
    for x in [2_440_000i64, 2_439_015, 2_455_080, 2_435_025, 1_767_000_000, 5_500_000] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.extend_from_slice(&1.5f64.to_le_bytes());
    for i in 0..10i64 {
        let flag: i16 = if i < 5 { 1 } else { 0 };
        v.extend_from_slice(&flag.to_le_bytes());
        v.extend_from_slice(&(100 + i).to_le_bytes());
        v.extend_from_slice(&(2_451_000 + i).to_le_bytes());
        v.extend_from_slice(&3i16.to_le_bytes());
    }
    for x in [2_600_000i64, 2_300_000, 2_700_000, 2_000_000] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    assert_eq!(v.len(), 379);
    v
}

fn main() {
    let frames: Vec<Vec<u8>> = (0..1000u32).map(|i| snap_quote_packet(40_000 + i)).collect();
    let iterations = 1_000usize;
    let start = Instant::now();
    let mut decoded = 0usize;
    for _ in 0..iterations {
        for frame in &frames {
            decoded += angel_decoder::decode(frame, 0, 0).len();
        }
    }
    let elapsed = start.elapsed();
    println!(
        "angel-decoder: decoded {decoded} snap-quote packets in {:?} ({:.0} packets/sec)",
        elapsed,
        decoded as f64 / elapsed.as_secs_f64()
    );
}
