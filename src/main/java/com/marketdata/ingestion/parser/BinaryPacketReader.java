package com.marketdata.ingestion.parser;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;

public final class BinaryPacketReader {

    private final ByteBuffer buffer;

    public BinaryPacketReader(byte[] bytes, int offset, int length) {
        this.buffer = ByteBuffer.wrap(bytes, offset, length);
        this.buffer.order(ByteOrder.BIG_ENDIAN); // Kite binary packets are strictly Big-Endian
    }

    public int remaining() {
        return buffer.remaining();
    }

    public short readShort() {
        return buffer.getShort();
    }

    public int readInt() {
        return buffer.getInt();
    }

    public long readUnsignedInt() {
        return buffer.getInt() & 0xFFFFFFFFL;
    }

    public long readLong() {
        return buffer.getLong();
    }

    public Instant readEpochSecondsTimestamp() {
        long seconds = buffer.getInt() & 0xFFFFFFFFL;
        return seconds == 0 ? null : Instant.ofEpochSecond(seconds);
    }

    public void skipBytes(int count) {
        buffer.position(buffer.position() + count);
    }
}