package com.marketdata.ingestion.parser;

import com.marketdata.ingestion.model.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Component
public class KiteBinaryPacketDecoder implements PacketDecoder {

    private static final Logger log = LoggerFactory.getLogger(KiteBinaryPacketDecoder.class);

    private static final int LTP_PACKET_BYTES = 8;
    private static final int INDEX_QUOTE_BYTES = 28;
    private static final int INDEX_FULL_BYTES = 32;
    private static final int QUOTE_PACKET_BYTES = 44;
    private static final int FULL_184_BYTES = 184;
    private static final int FULL_188_BYTES = 188;

    @Override
    public List<RawQuotePacket> decode(RawPacketEnvelope envelope) {
        if (envelope == null || envelope.payload() == null) {
            return Collections.emptyList();
        }

        byte[] payload = envelope.payload();
        int offset = envelope.offset();
        int totalLength = envelope.length();

        if (offset < 0 || totalLength < 2 || offset + totalLength > payload.length) {
            if (offset >= 0 && totalLength == 1 && offset < payload.length) {
                return Collections.emptyList();
            }
            log.warn("Corrupt packet frame received: offset={}, length={}, arrayLen={}",
                    offset, totalLength, payload.length);
            return Collections.emptyList();
        }

        ByteBuffer buffer = ByteBuffer.wrap(payload, offset, totalLength).order(ByteOrder.BIG_ENDIAN);
        int packetCount = buffer.getShort() & 0xFFFF;

        if (packetCount == 0) {
            return Collections.emptyList();
        }

        List<RawQuotePacket> decodedPackets = new ArrayList<>(packetCount);

        for (int i = 0; i < packetCount; i++) {
            if (buffer.remaining() < 2) {
                log.warn("Truncated frame: Expected packet length header missing at packet index {}/{}", i, packetCount);
                break;
            }

            int packetLength = buffer.getShort() & 0xFFFF;
            if (packetLength < LTP_PACKET_BYTES || buffer.remaining() < packetLength) {
                log.warn("Buffer underflow or invalid packetLength: declared={} bytes, remaining={} bytes at index {}",
                        packetLength, buffer.remaining(), i);
                break;
            }

            int packetStart = buffer.position();
            int packetLimit = packetStart + packetLength;

            try {
                ByteBuffer slice = buffer.slice().order(ByteOrder.BIG_ENDIAN);
                slice.limit(packetLength);

                RawQuotePacket packet = parseSinglePacket(slice, packetLength, envelope.ingressNanos());
                if (packet != null) {
                    decodedPackets.add(packet);
                }
            } catch (Exception e) {
                log.error("Failed decoding binary sub-packet at index {} (length={})", i, packetLength, e);
            } finally {
                buffer.position(packetLimit);
            }
        }

        return decodedPackets;
    }

    private RawQuotePacket parseSinglePacket(ByteBuffer buf, int packetLength, long ingressNanos) {
        long instrumentToken = buf.getInt() & 0xFFFFFFFFL;
        RawTickType tickType = RawTickType.fromLength(packetLength);

        return switch (tickType) {
            case LTP -> parseLtpPacket(buf, instrumentToken, ingressNanos);
            case INDEX_QUOTE -> parseIndexQuotePacket(buf, instrumentToken, packetLength, ingressNanos);
            case QUOTE -> parseQuotePacket(buf, instrumentToken, ingressNanos);
            case FULL_68 -> parseFullPacket(buf, instrumentToken, packetLength, RawTickType.FULL_68, ingressNanos);
            case FULL_OI -> parseFullPacket(buf, instrumentToken, packetLength, RawTickType.FULL_OI, ingressNanos);
            default -> {
                if (packetLength == INDEX_FULL_BYTES) {
                    yield parseIndexQuotePacket(buf, instrumentToken, packetLength, ingressNanos);
                }
                log.warn("Unrecognized packet signature length {} for token {}", packetLength, instrumentToken);
                yield null;
            }
        };
    }

    private RawQuotePacket parseLtpPacket(ByteBuffer buf, long token, long ingressNanos) {
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        return new RawQuotePacket(
                token, RawTickType.LTP, ltpPaise, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, null, null, null, ingressNanos
        );
    }

    private RawQuotePacket parseIndexQuotePacket(ByteBuffer buf, long token, int length, long ingressNanos) {
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        long highPaise = buf.getInt() & 0xFFFFFFFFL;
        long lowPaise = buf.getInt() & 0xFFFFFFFFL;
        long openPaise = buf.getInt() & 0xFFFFFFFFL;
        long closePaise = buf.getInt() & 0xFFFFFFFFL;
        // Bytes 24..27 in Index packet represent price change (4 bytes)
        if (buf.remaining() >= 4) {
            buf.getInt();
        }
        Instant exchangeTime = null;
        if (length >= INDEX_FULL_BYTES && buf.remaining() >= 4) {
            long exchangeSecs = buf.getInt() & 0xFFFFFFFFL;
            if (exchangeSecs > 0) {
                exchangeTime = Instant.ofEpochSecond(exchangeSecs);
            }
        }

        return new RawQuotePacket(
                token, RawTickType.INDEX_QUOTE, ltpPaise, 0, 0, 0, 0, 0,
                openPaise, highPaise, lowPaise, closePaise, 0, 0, 0, exchangeTime, null, null, ingressNanos
        );
    }

    private RawQuotePacket parseQuotePacket(ByteBuffer buf, long token, long ingressNanos) {
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        int lastQty = buf.getInt();
        long avgPricePaise = buf.getInt() & 0xFFFFFFFFL;
        long volume = buf.getInt() & 0xFFFFFFFFL;
        int totalBuyQty = buf.getInt();
        int totalSellQty = buf.getInt();
        long openPaise = buf.getInt() & 0xFFFFFFFFL;
        long highPaise = buf.getInt() & 0xFFFFFFFFL;
        long lowPaise = buf.getInt() & 0xFFFFFFFFL;
        long closePaise = buf.getInt() & 0xFFFFFFFFL;

        return new RawQuotePacket(
                token, RawTickType.QUOTE, ltpPaise, lastQty, avgPricePaise, volume,
                totalBuyQty, totalSellQty, openPaise, highPaise, lowPaise, closePaise,
                0, 0, 0, null, null, null, ingressNanos
        );
    }

    /**
     * Authoritative Kite Connect v3 Binary Wire Layout for Tradable FULL Packet (184 / 188 bytes):
     * Bytes 0..3    : instrumentToken (already read)
     * Bytes 4..7    : lastPrice (paise)
     * Bytes 8..11   : lastTradedQuantity
     * Bytes 12..15  : averageTradedPrice (paise)
     * Bytes 16..19  : volumeTraded
     * Bytes 20..23  : totalBuyQuantity
     * Bytes 24..27  : totalSellQuantity
     * Bytes 28..31  : openPrice (paise)
     * Bytes 32..35  : highPrice (paise)
     * Bytes 36..39  : lowPrice (paise)
     * Bytes 40..43  : closePrice (paise)
     * Bytes 44..47  : lastTradedTimestamp (epoch seconds)
     * Bytes 48..51  : openInterest
     * Bytes 52..55  : openInterestDayHigh
     * Bytes 56..59  : openInterestDayLow
     * Bytes 60..63  : exchangeTimestamp (epoch seconds)
     * Bytes 64..183 : 10 Market Depth entries (5 Bids, 5 Asks) * 12 bytes each = 120 bytes
     * (Optional Bytes 184..187: 4 trailing extension bytes if 188-byte frame)
     */
    private RawQuotePacket parseFullPacket(
            ByteBuffer buf,
            long token,
            int packetLength,
            RawTickType resolvedTickType,
            long ingressNanos
    ) {
        // 1. Read 40 bytes of Quote fields (Bytes 4..43)
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        int lastQty = buf.getInt();
        long avgPricePaise = buf.getInt() & 0xFFFFFFFFL;
        long volume = buf.getInt() & 0xFFFFFFFFL;
        int totalBuyQty = buf.getInt();
        int totalSellQty = buf.getInt();
        long openPaise = buf.getInt() & 0xFFFFFFFFL;
        long highPaise = buf.getInt() & 0xFFFFFFFFL;
        long lowPaise = buf.getInt() & 0xFFFFFFFFL;
        long closePaise = buf.getInt() & 0xFFFFFFFFL;

        // 2. Read lastTradedTimestamp (Bytes 44..47)
        long lastTradedSecs = buf.getInt() & 0xFFFFFFFFL;

        // 3. Read Open Interest fields BEFORE Market Depth as per Kite wire spec (Bytes 48..59)
        long oi = buf.getInt() & 0xFFFFFFFFL;
        long oiHigh = buf.getInt() & 0xFFFFFFFFL;
        long oiLow = buf.getInt() & 0xFFFFFFFFL;

        // 4. Read exchangeTimestamp (Bytes 60..63)
        long exchangeSecs = buf.getInt() & 0xFFFFFFFFL;
        // Task 2.17 fix: previously the last-traded timestamp was discarded whenever a genuine
        // exchange timestamp was also present (effectiveSecs = exchangeSecs > 0 ? exchangeSecs :
        // lastTradedSecs), silently losing a distinct, independently useful observation. Both wire
        // fields are now preserved as separate values and never again dropped once present.
        //
        // Part 5 (Prompt 5 of 5) / E1, closes KI-62: this decoder no longer bakes the
        // last-traded-timestamp fallback into exchangeTime itself -- doing so made a purely
        // substituted value indistinguishable from a genuine wire-sourced exchange timestamp by
        // the time ExchangeTimestampNormalizer saw it, causing it to always (and incorrectly)
        // label the substitution TimestampSource.EXCHANGE_WIRE. exchangeTime now faithfully
        // reflects only what the wire actually carried (null when exchangeSecs is absent); the
        // fallback-to-last-traded-timestamp substitution, and its correct
        // TimestampSource.LAST_TRADED_FALLBACK label, is now performed downstream by
        // ExchangeTimestampNormalizer, which has visibility into both raw values. The resulting
        // effective exchangeTimestamp value reaching NormalizedTick is unchanged for existing
        // consumers -- only its provenance label changes.
        Instant exchangeTime = exchangeSecs > 0 ? Instant.ofEpochSecond(exchangeSecs) : null;
        Instant lastTradedTime = lastTradedSecs > 0 ? Instant.ofEpochSecond(lastTradedSecs) : null;

        // 5. Read 120 bytes of Market Depth (Bytes 64..183)
        RawMarketDepth depth = parseMarketDepth(buf);

        // 6. Skip any trailing extension bytes if 188-byte packet (Bytes 184..187)
        if (packetLength > FULL_184_BYTES && buf.remaining() > 0) {
            buf.position(buf.position() + buf.remaining());
        }

        // Note: We emit RawTickType.FULL_OI whenever OI is present so downstream VolumeAndOiNormalizer preserves OI
        RawTickType effectiveType = (packetLength == FULL_184_BYTES || packetLength == FULL_188_BYTES)
                ? RawTickType.FULL_OI
                : resolvedTickType;

        return new RawQuotePacket(
                token, effectiveType,
                ltpPaise, lastQty, avgPricePaise, volume, totalBuyQty, totalSellQty,
                openPaise, highPaise, lowPaise, closePaise, oi, oiHigh, oiLow,
                exchangeTime, lastTradedTime, depth, ingressNanos
        );
    }

    private RawMarketDepth parseMarketDepth(ByteBuffer buf) {
        RawDepthLevel[] bids = new RawDepthLevel[5];
        for (int i = 0; i < 5; i++) {
            int qty = buf.getInt();
            long pricePaise = buf.getInt() & 0xFFFFFFFFL;
            int orders = buf.getShort() & 0xFFFF;
            buf.getShort(); // Consume 2-byte alignment padding explicitly (12 bytes total per depth entry)
            bids[i] = new RawDepthLevel(qty, pricePaise, orders);
        }

        RawDepthLevel[] asks = new RawDepthLevel[5];
        for (int i = 0; i < 5; i++) {
            int qty = buf.getInt();
            long pricePaise = buf.getInt() & 0xFFFFFFFFL;
            int orders = buf.getShort() & 0xFFFF;
            buf.getShort(); // Consume 2-byte alignment padding explicitly (12 bytes total per depth entry)
            asks[i] = new RawDepthLevel(qty, pricePaise, orders);
        }

        return new RawMarketDepth(bids, asks);
    }
}