//! Real end-to-end proof: decode -> normalize -> map -> validate -> dedup -> publish
//! to an ACTUAL Kafka broker (no mock). Run against the project's docker-compose
//! Kafka service (`kafka` container, host port 9092) with:
//!
//!   cargo run --release --bin publish_demo
//!
//! Verify delivery independently with, e.g.:
//!   docker exec <kafka-container> /opt/kafka/bin/kafka-console-consumer.sh \
//!     --bootstrap-server localhost:29092 --topic marketdata.rust.dataplane.test \
//!     --from-beginning --max-messages 10

use data_plane::kafka_publisher::KafkaEventPublisher;
use data_plane::mapping::InMemoryInstrumentMapper;
use data_plane::pipeline::{Outcome, Pipeline};
use kite_decoder::decode;
use std::env;
use std::sync::Arc;

const TOPIC: &str = "marketdata.rust.dataplane.test";

fn ltp_frame(token: i32, price_paise: i32) -> Vec<u8> {
    let mut packet = Vec::with_capacity(8);
    packet.extend_from_slice(&token.to_be_bytes());
    packet.extend_from_slice(&price_paise.to_be_bytes());

    let mut frame = Vec::new();
    frame.extend_from_slice(&1u16.to_be_bytes());
    frame.extend_from_slice(&(packet.len() as u16).to_be_bytes());
    frame.extend_from_slice(&packet);
    frame
}

fn main() {
    let brokers = env::args()
        .nth(1)
        .unwrap_or_else(|| "localhost:9092".to_string());
    let count: usize = env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);

    println!("publish_demo: connecting to Kafka at {brokers}, topic={TOPIC}, events={count}");

    let mapper = InMemoryInstrumentMapper::new();
    mapper.upsert("kite", 256265, "NSE:NIFTY50-INDEX");
    let mut pipeline = Pipeline::new("kite", Arc::new(mapper), 1024);

    let mut publisher = match KafkaEventPublisher::connect(vec![brokers.clone()], TOPIC) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("FATAL: could not connect to Kafka at {brokers}: {e:?}");
            std::process::exit(1);
        }
    };

    let mut published = 0usize;
    let mut rejected = 0usize;
    let mut duplicates = 0usize;
    let mut publish_errors = 0usize;

    for i in 0..count {
        // Vary price slightly so most events are genuinely new, but also replay one
        // exact duplicate every 5th iteration to prove dedup works on live traffic too.
        let price = if i % 5 == 0 && i > 0 { 100000 } else { 100000 + i as i32 };
        let frame = ltp_frame(256265, price);
        let decoded = decode(&frame, 0, 0);

        for packet in &decoded {
            match pipeline.process(packet) {
                Outcome::Accepted(event) => match publisher.publish(&event) {
                    Ok(()) => {
                        published += 1;
                        println!(
                            "published #{i}: instrument={:?} price_paise={} topic={}",
                            event.canonical_instrument_id, event.last_price_paise, TOPIC
                        );
                    }
                    Err(e) => {
                        publish_errors += 1;
                        eprintln!("publish error on event #{i}: {e:?}");
                    }
                },
                Outcome::Duplicate => {
                    duplicates += 1;
                    println!("duplicate suppressed #{i} (not published, not lost - counted)");
                }
                Outcome::Rejected(reason) => {
                    rejected += 1;
                    eprintln!("rejected #{i}: {reason:?}");
                }
            }
        }
    }

    let snapshot = pipeline.metrics.snapshot();
    println!("--- publish_demo summary ---");
    println!("published        : {published}");
    println!("duplicates       : {duplicates}");
    println!("rejected         : {rejected}");
    println!("publish_errors   : {publish_errors}");
    println!("metrics snapshot : {snapshot:?}");

    if publish_errors > 0 {
        std::process::exit(2);
    }
}
