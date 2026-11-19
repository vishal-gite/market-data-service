//! Decoder for the Angel One SmartAPI "WebSocket Streaming 2.0" binary response format.
//!
//! Protocol provenance (every offset in `decoder.rs` was transcribed from, and
//! re-checked against, these sources):
//! - Official: SmartAPI developer portal, "WebSocket Streaming 2.0"
//!   (<https://smartapi.angelbroking.com/docs/WebSocket2>, page id `/docs/WebSocketStreaming`):
//!   "Response Contract for LTP, Quote and Snap Quote mode" (Section-1 Payload table with
//!   field start positions and sizes), "Section-2) Best Five Data" table, the
//!   Little Endian byte-order statement and the price-scale note ("All prices are in
//!   paise. For currencies, the int 32 price values should be divided by 10000000.0").
//!   The portal is a single-page app; the tables were read from its published bundle
//!   `https://smartapi.angelbroking.com/static/js/main.d7c2fe12.js`.
//! - Official SDK (Angel One's own GitHub organisation):
//!   `angel-one/smartapi-python`, file `SmartApi/smartWebSocketV2.py`, methods
//!   `_parse_binary_data` / `_parse_best_5_buy_and_sell_data`
//!   (<https://github.com/angel-one/smartapi-python/blob/main/SmartApi/smartWebSocketV2.py>).
//!   Every offset/width below matches both sources byte-for-byte.
//!
//! DEPTH mode (subscription mode 4, "20-level depth") is NOT decoded: it is absent from
//! the official Response Contract (which documents modes 1-3 only) and appears solely in
//! the SDK. See `decoder.rs` for details.
//!
//! This crate produces the provider-neutral [`kite_decoder::RawQuotePacket`] model so
//! the sidecar can dispatch to it through the same call shape as `kite_decoder::decode`
//! and `dhan_decoder::decode`. It never calls any Kite (or Dhan) decode logic.

pub mod decoder;

pub use decoder::{
    composite_instrument_token, decode, decode_packets, price_to_paise, AngelPacket, ExchangeType,
    SubscriptionMode, BEST_FIVE_ENTRY_BYTES, LTP_PACKET_BYTES, QUOTE_PACKET_BYTES, SNAP_QUOTE_PACKET_BYTES,
    TOKEN_FIELD_BYTES,
};
pub use kite_decoder::{RawDepthLevel, RawMarketDepth, RawQuotePacket, RawTickType};
