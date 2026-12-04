package io.minaret.messaging.wire;

import java.util.Arrays;
import java.util.UUID;

/**
 * The wire encoding for a UUID: base64url over its 16 raw bytes in RFC-4122 (big-endian) order,
 * unpadded, so exactly 22 characters instead of 36.
 *
 * This is the one place the three runtimes are easiest to get silently wrong, and the reason it is a
 * type of its own rather than two inline calls. Java needs no byte-order correction:
 * getMostSignificantBits/getLeastSignificantBits are already the RFC-4122 byte order.
 *
 * Works straight between characters and the two longs, as broker's Guids does between buffer bytes
 * and longs: 22 sextets are 132 bits, the first 64 msb, the next 64 lsb, and the last 4 padding,
 * ignored on read. Every frame header holds up to three ids, so no byte[], ByteBuffer or Base64 call
 * sits in between.
 *
 * Pinned by the same literal both WireTests and wire.test.js pin:
 * 00112233-4455-6677-8899-aabbccddeeff encodes to ABEiM0RVZneImaq7zN3u_w.
 */
public final class Guids {

    /**
     * base64url of 16 bytes, unpadded. A segment of any other length is not a UUID and is rejected
     * without even attempting to decode it.
     */
    public static final int ENCODED_LENGTH = 22;

    private static final char[] ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".toCharArray();

    private static final byte[] SEXTET = new byte[128];

    static {
        Arrays.fill(SEXTET, (byte) -1);
        for (int i = 0; i < ALPHABET.length; i++) SEXTET[ALPHABET[i]] = (byte) i;
    }

    private Guids() {
    }

    public static String encode(UUID value) {
        StringBuilder out = new StringBuilder(ENCODED_LENGTH);
        appendTo(out, value);
        return out.toString();
    }

    /** Appends the 22-character encoding. Wire.writeHeader writes every id through it. */
    public static void appendTo(StringBuilder out, UUID value) {
        long msb = value.getMostSignificantBits();
        long lsb = value.getLeastSignificantBits();
        for (int shift = 58; shift >= 4; shift -= 6) out.append(ALPHABET[(int) (msb >>> shift) & 0x3f]);
        out.append(ALPHABET[(int) (((msb & 0xf) << 2) | (lsb >>> 62))]);
        for (int shift = 56; shift >= 2; shift -= 6) out.append(ALPHABET[(int) (lsb >>> shift) & 0x3f]);
        out.append(ALPHABET[(int) ((lsb & 0x3) << 4)]);
    }

    public static UUID decode(CharSequence segment) {
        return decode(segment, 0, segment.length());
    }

    /**
     * Decodes the to/from/replyTo segment at [start, end), answering null when it is not a well-formed
     * encoded UUID. Callers distinguish "absent" (an empty segment, handled before this is reached)
     * from "malformed" (this answering null), because the two are a valid frame and a droppable one
     * respectively.
     *
     * Wire.parseHeader calls it on ranges of the received frame, so no segment is copied out first.
     */
    public static UUID decode(CharSequence text, int start, int end) {
        if (end - start != ENCODED_LENGTH) return null;

        long msb = 0;
        for (int i = start; i < start + 10; i++) {
            int s = sextet(text.charAt(i));
            if (s < 0) return null;
            msb = (msb << 6) | s;
        }

        int pivot = sextet(text.charAt(start + 10));
        if (pivot < 0) return null;
        msb = (msb << 4) | (pivot >>> 2);
        long lsb = pivot & 0x3;

        for (int i = start + 11; i < start + 21; i++) {
            int s = sextet(text.charAt(i));
            if (s < 0) return null;
            lsb = (lsb << 6) | s;
        }

        int last = sextet(text.charAt(start + 21));
        if (last < 0) return null;
        lsb = (lsb << 2) | (last >>> 4);

        return new UUID(msb, lsb);
    }

    private static int sextet(char c) {
        return c < 128 ? SEXTET[c] : -1;
    }

}
