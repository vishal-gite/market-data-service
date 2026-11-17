package com.marketdata.common.utils;

public final class FastNumberUtils {

    private FastNumberUtils() {}

    /**
     * Parses unsigned integer from ASCII bytes without creating a String object.
     */
    public static int parseAsciiInt(byte[] bytes, int offset, int length) {
        int result = 0;
        for (int i = 0; i < length; i++) {
            byte b = bytes[offset + i];
            if (b < '0' || b > '9') {
                throw new NumberFormatException("Non-numeric ASCII byte encountered: " + (char) b);
            }
            result = result * 10 + (b - '0');
        }
        return result;
    }

    public static boolean isPowerOfTwo(int number) {
        return number > 0 && ((number & (number - 1)) == 0);
    }
}