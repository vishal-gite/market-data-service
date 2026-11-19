//! Minimal std-only throughput measurement (no criterion dependency, to avoid any
//! network/crates.io requirement for this offline-verifiable crate). This measures
//! *this process's* decode throughput on one machine; it is a basic engineering
//! signal, not a statistically rigorous benchmark. Treat the numbers as directional
//! only, and always compare against an equivalent Java measurement run on the same
//! machine in the same session before drawing any "Rust is faster" conclusion.

use std::time::Instant;

fn full_packet(token: i32) -> Vec<u8> {
    let mut v = Vec::with_capacity(184);
    let put = |v: &mut Vec<u8>, x: i32| v.extend_from_slice(&x.to_be_bytes());
    put(&mut v, token);
    put(&mut v, 12345);
    put(&mut v, 12);
    put(&mut v, 12000);
    put(&mut v, 750);
    put(&mut v, 400);
    put(&mut v, 350);
    put(&mut v, 11000);
    put(&mut v, 13000);
    put(&mut v, 10000);
    put(&mut v, 10500);
    put(&mut v, 1_766_999_900);
    put(&mut v, 900);
    put(&mut v, 1000);
    put(&mut v, 800);
    put(&mut v, 1_767_000_000);
    for i in 0..10i32 {
        let qty = if i < 5 { 12 + i } else { 20 + i };
        put(&mut v, qty);
        put(&mut v, 12300 + i);
        v.extend_from_slice(&((2 + i) as u16).to_be_bytes());
        v.extend_from_slice(&0u16.to_be_bytes());
    }
    v
}

fn frame_of(n: usize) -> Vec<u8> {
    let packets: Vec<Vec<u8>> = (0..n).map(|i| full_packet(1000 + i as i32)).collect();
    let mut total = 2usize;
    for p in &packets {
        total += 2 + p.len();
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(packets.len() as u16).to_be_bytes());
    for p in &packets {
        out.extend_from_slice(&(p.len() as u16).to_be_bytes());
        out.extend_from_slice(p);
    }
    out
}

fn main() {
    const PACKETS_PER_FRAME: usize = 100;
    const FRAMES: usize = 20_000; // 2,000,000 decoded packets total
    let frame = frame_of(PACKETS_PER_FRAME);

    let start = Instant::now();
    let mut decoded_count: u64 = 0;
    for _ in 0..FRAMES {
        let decoded = kite_decoder::decode(std::hint::black_box(&frame), 0, 0);
        decoded_count += decoded.len() as u64;
    }
    let elapsed = start.elapsed();

    let total_packets = decoded_count;
    let events_per_sec = total_packets as f64 / elapsed.as_secs_f64();
    let ns_per_packet = elapsed.as_nanos() as f64 / total_packets as f64;

    println!("kite-decoder throughput benchmark (std::time only, single-threaded)");
    println!("  frames decoded        : {FRAMES}");
    println!("  packets per frame      : {PACKETS_PER_FRAME}");
    println!("  total packets decoded  : {total_packets}");
    println!("  wall time              : {:.3} s", elapsed.as_secs_f64());
    println!("  throughput             : {:.0} packets/sec", events_per_sec);
    println!("  mean latency/packet    : {:.1} ns", ns_per_packet);
}
