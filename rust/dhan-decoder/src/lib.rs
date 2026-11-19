//! Decoder for the DhanHQ v2 Live Market Feed binary response format.
//!
//! Protocol provenance (every offset in `decoder.rs` was transcribed from, and
//! re-checked against, these official pages):
//! - <https://dhanhq.co/docs/v2/live-market-feed/> (response header, Ticker, Prev Close,
//!   Quote, OI, Full packet and Feed Disconnect layouts; Little Endian byte order)
//! - <https://dhanhq.co/docs/v2/annexure/> (Feed Response Codes, Exchange Segment enum,
//!   Data API disconnection reason codes)
//!
//! Field signedness (unsigned quantities / security id) additionally cross-checked
//! against Dhan's own official Python SDK `dhan-oss/DhanHQ-py`
//! (`src/dhanhq/marketfeed.py`, e.g. `struct.unpack('<BHBIfHIfIIIffff', data[0:50])`).
//!
//! This crate produces the provider-neutral [`kite_decoder::RawQuotePacket`] model so
//! the sidecar can dispatch to either decoder through the same call shape. It never
//! calls any Kite decode logic.

pub mod decoder;

pub use decoder::{
    composite_instrument_token, decode, decode_messages, price_to_paise, DhanMessage,
    ExchangeSegment, FeedResponseCode, FEED_DISCONNECT_PACKET_BYTES, FULL_PACKET_BYTES,
    HEADER_BYTES, MARKET_STATUS_PACKET_BYTES, OI_PACKET_BYTES, PREV_CLOSE_PACKET_BYTES,
    QUOTE_PACKET_BYTES, TICKER_PACKET_BYTES,
};
pub use kite_decoder::{RawDepthLevel, RawMarketDepth, RawQuotePacket, RawTickType};
