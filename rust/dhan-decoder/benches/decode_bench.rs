//! Minimal std-only throughput measurement (no criterion dependency, mirroring
//! kite-decoder's bench). Directional engineering signal only, not a rigorous benchmark.

use std::time::Instant;

fn full_packet(security_id: u32) -> Vec<u8> {
    let mut v = Vec::with_capacity(162);
    v.push(8);
    v.extend_from_slice(&162u16.to_le_bytes());
    v.push(2);
    v.extend_from_slice(&security_id.to_le_bytes());
    v.extend_from_slice(&24_510.35f32.to_le_bytes());
    v.extend_from_slice(&25u16.to_le_bytes());
    for x in [1_767_000_200u32] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.extend_from_slice(&24_480.20f32.to_le_bytes());
    for x in [9_876_543u32, 111_000, 222_000, 5_500_000, 5_600_000, 5_400_000] {
        v.extend_from_slice(&x.to_le_bytes());
    }
    for p in [24_400.00f32, 24_390.15, 24_550.80, 24_350.25] {
        v.extend_from_slice(&p.to_le_bytes());
    }
    for level in 0..5u32 {
        v.extend_from_slice(&(100 + level).to_le_bytes());
        v.extend_from_slice(&(200 + level).to_le_bytes());
        v.extend_from_slice(&3u16.to_le_bytes());
        v.extend_from_slice(&7u16.to_le_bytes());
        v.extend_from_slice(&24_510.00f32.to_le_bytes());
        v.extend_from_slice(&24_510.40f32.to_le_bytes());
    }
    assert_eq!(v.len(), 162);
    v
}

fn main() {
    let frames: Vec<Vec<u8>> = (0..1000u32).map(|i| full_packet(40_000 + i)).collect();
    let iterations = 1_000usize;
    let start = Instant::now();
    let mut decoded = 0usize;
    for _ in 0..iterations {
        for frame in &frames {
            decoded += dhan_decoder::decode(frame, 0, 0).len();
        }
    }
    let elapsed = start.elapsed();
    println!(
        "dhan-decoder: decoded {decoded} full packets in {:?} ({:.0} packets/sec)",
        elapsed,
        decoded as f64 / elapsed.as_secs_f64()
    );
}
