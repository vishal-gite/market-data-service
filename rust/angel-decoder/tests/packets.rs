//! Byte-level integration tests for the Angel One SmartAPI WebSocket Streaming 2.0
//! binary format. Every fixture is assembled field-by-field from the official
//! "Response Contract for LTP, Quote and Snap Quote mode" table (start positions and
//! sizes), which the official SDK's `_parse_binary_data` mirrors exactly. Field
//! positions are asserted while building so a fixture can never drift from the
//! documented offsets.

use angel_decoder::{
    composite_instrument_token, decode, decode_packets, AngelPacket, RawTickType, LTP_PACKET_BYTES,
    QUOTE_PACKET_BYTES, SNAP_QUOTE_PACKET_BYTES,
};

struct Builder(Vec<u8>);

impl Builder {
    fn new(mode: u8, exchange_type: u8, token: &str) -> Builder {
        let mut v = vec![mode, exchange_type];
        let mut field = [0u8; 25];
        field[..token.len()].copy_from_slice(token.as_bytes());
        v.extend_from_slice(&field);
        Builder(v)
    }
    fn i64_at(mut self, expected_offset: usize, value: i64) -> Builder {
        assert_eq!(self.0.len(), expected_offset, "fixture drifted from documented offset");
        self.0.extend_from_slice(&value.to_le_bytes());
        self
    }
    fn f64_at(mut self, expected_offset: usize, value: f64) -> Builder {
        assert_eq!(self.0.len(), expected_offset, "fixture drifted from documented offset");
        self.0.extend_from_slice(&value.to_le_bytes());
        self
    }
    fn best_five_entry(mut self, flag: i16, quantity: i64, price: i64, orders: i16) -> Builder {
        self.0.extend_from_slice(&flag.to_le_bytes());
        self.0.extend_from_slice(&quantity.to_le_bytes());
        self.0.extend_from_slice(&price.to_le_bytes());
        self.0.extend_from_slice(&orders.to_le_bytes());
        self
    }
    fn build(self) -> Vec<u8> {
        self.0
    }
}

const EXCHANGE_MILLIS: i64 = 1_767_000_000_789;

fn ltp_packet(exchange: u8, token: &str, ltp: i64) -> Vec<u8> {
    let v = Builder::new(1, exchange, token)
        .i64_at(27, 1001) // sequence number
        .i64_at(35, EXCHANGE_MILLIS)
        .i64_at(43, ltp)
        .build();
    assert_eq!(v.len(), LTP_PACKET_BYTES);
    v
}

fn quote_body(mode: u8, exchange: u8, token: &str) -> Builder {
    Builder::new(mode, exchange, token)
        .i64_at(27, 2002)
        .i64_at(35, EXCHANGE_MILLIS)
        .i64_at(43, 2_451_035) // LTP 24510.35
        .i64_at(51, 25) // LTQ
        .i64_at(59, 2_448_020) // ATP
        .i64_at(67, 9_876_543) // volume
        .f64_at(75, 111_000.0) // total buy qty
        .f64_at(83, 222_000.0) // total sell qty
        .i64_at(91, 2_440_000) // open
        .i64_at(99, 2_455_080) // high
        .i64_at(107, 2_435_025) // low
        .i64_at(115, 2_439_015) // close
}

fn quote_packet() -> Vec<u8> {
    let v = quote_body(2, 2, "35001").build();
    assert_eq!(v.len(), QUOTE_PACKET_BYTES);
    v
}

fn snap_quote_packet(exchange: u8, token: &str) -> Vec<u8> {
    let mut b = quote_body(3, exchange, token)
        .i64_at(123, 1_767_000_000) // last traded timestamp
        .i64_at(131, 5_500_000) // open interest
        .f64_at(139, 1.25); // OI change % (documented as garbage)
    assert_eq!(b.0.len(), 147);
    // Interleaved buy/sell flags prove the decoder splits by flag, not by position.
    for i in 0..5i64 {
        b = b
            .best_five_entry(1, 100 + i, 2_451_000 - i * 5, 3 + i as i16)
            .best_five_entry(0, 200 + i, 2_451_040 + i * 5, 7 + i as i16);
    }
    let v = b
        .i64_at(347, 2_696_000) // upper circuit
        .i64_at(355, 2_206_000) // lower circuit
        .i64_at(363, 2_700_000) // 52w high
        .i64_at(371, 2_000_000) // 52w low
        .build();
    assert_eq!(v.len(), SNAP_QUOTE_PACKET_BYTES);
    v
}

#[test]
fn ltp_packet_decodes() {
    let out = decode(&ltp_packet(1, "2885", 152_035), 11, 22);
    assert_eq!(out.len(), 1);
    let p = &out[0];
    assert_eq!(p.tick_type, RawTickType::Ltp);
    assert_eq!(p.instrument_token, composite_instrument_token(1, 2885));
    assert_eq!(p.last_price_paise, 152_035);
    assert_eq!(p.exchange_timestamp_epoch_secs, Some(1_767_000_000));
    assert_eq!(p.volume_traded, 0);
    assert!(p.depth.is_none());
    assert_eq!((p.ingress_nanos, p.receive_timestamp_epoch_micros), (11, 22));
}

#[test]
fn ltp_packet_exposes_sequence_number() {
    let out = decode_packets(&ltp_packet(1, "2885", 1), 0, 0);
    match &out[..] {
        [AngelPacket::Tick { sequence_number, .. }] => assert_eq!(*sequence_number, 1001),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn quote_packet_decodes_all_fields() {
    let out = decode(&quote_packet(), 0, 0);
    assert_eq!(out.len(), 1);
    let p = &out[0];
    assert_eq!(p.tick_type, RawTickType::Quote);
    assert_eq!(p.instrument_token, composite_instrument_token(2, 35001));
    assert_eq!(p.last_price_paise, 2_451_035);
    assert_eq!(p.last_traded_quantity, 25);
    assert_eq!(p.average_traded_price_paise, 2_448_020);
    assert_eq!(p.volume_traded, 9_876_543);
    assert_eq!(p.total_buy_quantity, 111_000);
    assert_eq!(p.total_sell_quantity, 222_000);
    assert_eq!(p.open_price_paise, 2_440_000);
    assert_eq!(p.high_price_paise, 2_455_080);
    assert_eq!(p.low_price_paise, 2_435_025);
    assert_eq!(p.close_price_paise, 2_439_015);
    assert_eq!(p.open_interest, 0);
    assert!(p.depth.is_none());
}

#[test]
fn snap_quote_packet_decodes_oi_and_best_five() {
    let out = decode(&snap_quote_packet(2, "35001"), 0, 0);
    assert_eq!(out.len(), 1);
    let p = &out[0];
    assert_eq!(p.tick_type, RawTickType::FullOi);
    assert_eq!(p.last_price_paise, 2_451_035);
    assert_eq!(p.close_price_paise, 2_439_015);
    assert_eq!(p.open_interest, 5_500_000);
    let depth = p.depth.expect("snap quote carries best five");
    for i in 0..5usize {
        assert_eq!(depth.buy_levels[i].quantity, 100 + i as i32);
        assert_eq!(depth.buy_levels[i].price_in_paise, 2_451_000 - i as i64 * 5);
        assert_eq!(depth.buy_levels[i].orders, 3 + i as i32);
        assert_eq!(depth.sell_levels[i].quantity, 200 + i as i32);
        assert_eq!(depth.sell_levels[i].price_in_paise, 2_451_040 + i as i64 * 5);
        assert_eq!(depth.sell_levels[i].orders, 7 + i as i32);
    }
}

#[test]
fn currency_prices_are_scaled_from_1e7_rupee_to_paise() {
    // USDINR-style quote: 84.5025 rupee = 845_025_000 raw -> rounds to 8450 paise.
    let out = decode(&ltp_packet(13, "1234", 845_025_000), 0, 0);
    assert_eq!(out[0].last_price_paise, 8_450);
    assert_eq!(out[0].instrument_token, composite_instrument_token(13, 1234));

    let snap = decode(&snap_quote_packet(13, "1234"), 0, 0);
    // 2_451_035 raw * 1e-7 rupee = 0.2451 rupee -> 25 paise (rounded)
    assert_eq!(snap[0].last_price_paise, 25);
    assert_eq!(snap[0].depth.unwrap().buy_levels[0].price_in_paise, 25);
}

#[test]
fn same_token_on_different_exchange_types_does_not_collide() {
    let mut payload = ltp_packet(1, "500", 10);
    payload.extend(ltp_packet(3, "500", 20));
    let out = decode(&payload, 0, 0);
    assert_eq!(out.len(), 2);
    assert_ne!(out[0].instrument_token, out[1].instrument_token);
}

#[test]
fn concatenated_packets_continue_at_next_boundary() {
    let mut payload = ltp_packet(1, "2885", 1);
    payload.extend(quote_packet());
    payload.extend(snap_quote_packet(5, "426268"));
    let ticks: Vec<_> = decode(&payload, 0, 0).into_iter().map(|p| p.tick_type).collect();
    assert_eq!(ticks, vec![RawTickType::Ltp, RawTickType::Quote, RawTickType::FullOi]);
}

#[test]
fn truncated_packet_keeps_previous_and_never_panics() {
    let mut payload = ltp_packet(1, "2885", 1);
    let quote = quote_packet();
    payload.extend_from_slice(&quote[..100]);
    assert_eq!(decode(&payload, 0, 0).len(), 1);
    for len in 0..SNAP_QUOTE_PACKET_BYTES {
        assert!(decode(&snap_quote_packet(1, "1")[..len], 0, 0).len() <= 1);
    }
}

#[test]
fn depth_mode_is_not_decoded() {
    // Mode 4 (SDK-only 20-level depth) is deliberately unsupported.
    let mut payload = vec![4u8, 1];
    payload.extend_from_slice(&[0u8; 441]);
    assert!(decode(&payload, 0, 0).is_empty());
    assert_eq!(
        decode_packets(&payload, 0, 0),
        vec![AngelPacket::Unsupported { mode: 4, exchange_type: 1 }]
    );
}

#[test]
fn unknown_mode_or_exchange_type_yields_nothing() {
    let mut bad_mode = ltp_packet(1, "2885", 1);
    bad_mode[0] = 9;
    assert!(decode(&bad_mode, 0, 0).is_empty());
    let mut bad_exchange = ltp_packet(1, "2885", 1);
    bad_exchange[1] = 6;
    assert!(decode(&bad_exchange, 0, 0).is_empty());
}

#[test]
fn non_numeric_token_is_not_emitted() {
    let payload = ltp_packet(7, "CASTOR19MAR2027", 500_000);
    assert!(decode(&payload, 0, 0).is_empty());
    assert_eq!(
        decode_packets(&payload, 0, 0),
        vec![AngelPacket::NonNumericToken { mode: 1, exchange_type: 7, token: "CASTOR19MAR2027".to_string() }]
    );
}

#[test]
fn zero_exchange_timestamp_is_absent() {
    let mut payload = ltp_packet(1, "2885", 1);
    payload[35..43].copy_from_slice(&0i64.to_le_bytes());
    assert_eq!(decode(&payload, 0, 0)[0].exchange_timestamp_epoch_secs, None);
}
