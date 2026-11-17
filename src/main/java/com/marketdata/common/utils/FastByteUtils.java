package com.marketdata.common.utils;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public final class FastByteUtils {

    private FastByteUtils() {}

    public static short readShortBigEndian(byte[] src, int offset) {
        return (short) ((src[offset] << 8) | (src[offset + 1] & 0xFF));
    }

    public static int readIntBigEndian(byte[] src, int offset) {
        return ((src[offset] & 0xFF) << 24) |
                ((src[offset + 1] & 0xFF) << 16) |
                ((src[offset + 2] & 0xFF) << 8) |
                (src[offset + 3] & 0xFF);
    }

    public static long readUnsignedIntBigEndian(byte[] src, int offset) {
        return readIntBigEndian(src, offset) & 0xFFFFFFFFL;
    }

    public static ByteBuffer wrapBigEndian(byte[] data, int offset, int length) {
        ByteBuffer buf = ByteBuffer.wrap(data, offset, length);
        buf.order(ByteOrder.BIG_ENDIAN);
        return buf;
    }
}