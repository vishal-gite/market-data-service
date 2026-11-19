package com.marketdata.auth.service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.Locale;

/**
 * RFC 6238 TOTP (HMAC-SHA1, 30-second step, 6 digits) - the parameters of the standard
 * authenticator-app TOTP that Angel One's "Enable TOTP" flow issues as a base32 secret/QR code
 * and that its {@code loginByPassword} API expects in the {@code totp} field. Implemented with
 * the JDK only (no commons-codec dependency) and verified against the RFC 6238 Appendix B
 * SHA1 test vectors.
 */
public final class TotpGenerator {

    static final int DIGITS = 6;
    static final long STEP_SECONDS = 30;
    private static final String BASE32_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

    private TotpGenerator() {
    }

    public static String generate(String base32Secret, Instant at) {
        return generate(decodeBase32(base32Secret), at.getEpochSecond() / STEP_SECONDS);
    }

    static String generate(byte[] key, long counter) {
        try {
            Mac mac = Mac.getInstance("HmacSHA1");
            mac.init(new SecretKeySpec(key, "HmacSHA1"));
            byte[] hash = mac.doFinal(ByteBuffer.allocate(8).putLong(counter).array());
            int offset = hash[hash.length - 1] & 0x0F;
            int binary = ((hash[offset] & 0x7F) << 24)
                    | ((hash[offset + 1] & 0xFF) << 16)
                    | ((hash[offset + 2] & 0xFF) << 8)
                    | (hash[offset + 3] & 0xFF);
            return String.format(Locale.ROOT, "%0" + DIGITS + "d", binary % 1_000_000);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA1 unavailable", e);
        }
    }

    /** RFC 4648 base32 decoding; whitespace, hyphens and '=' padding are ignored, case-insensitive. */
    static byte[] decodeBase32(String secret) {
        if (secret == null) {
            throw new IllegalArgumentException("TOTP secret is missing");
        }
        String normalized = secret.replaceAll("[\\s=-]", "").toUpperCase(Locale.ROOT);
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException("TOTP secret is empty");
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(normalized.length() * 5 / 8);
        int buffer = 0;
        int bits = 0;
        for (int i = 0; i < normalized.length(); i++) {
            int value = BASE32_ALPHABET.indexOf(normalized.charAt(i));
            if (value < 0) {
                throw new IllegalArgumentException("TOTP secret is not valid base32");
            }
            buffer = (buffer << 5) | value;
            bits += 5;
            if (bits >= 8) {
                out.write((buffer >> (bits - 8)) & 0xFF);
                bits -= 8;
            }
        }
        return out.toByteArray();
    }
}
