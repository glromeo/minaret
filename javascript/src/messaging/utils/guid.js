/**
 * Guid <-> base64url of the 16 raw bytes, RFC-4122 big-endian, unpadded — exactly 22 chars on the
 * wire against 36 in canonical form. Mirrors runtime's Guids.
 *
 * Big-endian is part of the wire contract, not an implementation detail: a little-endian layout of
 * the first three fields would be self-consistent locally but would match no other implementation.
 *
 * Works straight between characters and a reused 16-byte scratch, with no regex, btoa/atob or
 * intermediate hex string: every frame header carries up to three ids. Both directions run
 * synchronously to completion, so the scratch is never shared across a call.
 *
 * Pinned by the same literal runtime's and broker's WireTest pin:
 * 00112233-4455-6677-8899-aabbccddeeff encodes to ABEiM0RVZneImaq7zN3u_w.
 */

const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, "0"));

/** char code -> its base64url sextet, or -1. */
const SEXTET = new Int8Array(128).fill(-1);
for (let i = 0; i < ALPHABET.length; i++) SEXTET[ALPHABET.charCodeAt(i)] = i;

/** char code -> its hex digit's value, or -1. */
const NIBBLE = new Int8Array(128).fill(-1);
for (let i = 0; i < 16; i++) {
    NIBBLE[i.toString(16).charCodeAt(0)] = i;
    NIBBLE[i.toString(16).toUpperCase().charCodeAt(0)] = i;
}

/** The number of base64url chars 16 bytes always produce, unpadded. */
export const GUID_CHARS = 22;

const GUID_BYTES = 16;

const BYTES = new Uint8Array(GUID_BYTES);

const HYPHEN = 45;

function toHyphenated(b) {
    return HEX[b[0]] + HEX[b[1]] + HEX[b[2]] + HEX[b[3]] + "-"
        + HEX[b[4]] + HEX[b[5]] + "-"
        + HEX[b[6]] + HEX[b[7]] + "-"
        + HEX[b[8]] + HEX[b[9]] + "-"
        + HEX[b[10]] + HEX[b[11]] + HEX[b[12]] + HEX[b[13]] + HEX[b[14]] + HEX[b[15]];
}

/**
 * Encodes a Guid of 32 hex digits, hyphens anywhere (canonically 8-4-4-4-12), into its wire form.
 */
export function encodeGuid(guid) {
    let digits = 0;
    for (let i = 0; i < guid.length; i++) {
        const code = guid.charCodeAt(i);
        if (code === HYPHEN) continue;

        const value = code < 128 ? NIBBLE[code] : -1;
        if (value < 0 || digits === 32) throw new Error(`not a guid: ${guid}`);

        if (digits % 2 === 0) BYTES[digits >> 1] = value << 4;
        else BYTES[digits >> 1] |= value;
        digits++;
    }
    if (digits !== 32) throw new Error(`not a guid: ${guid}`);

    let encoded = "";
    for (let i = 0; i < 15; i += 3) {
        const triple = (BYTES[i] << 16) | (BYTES[i + 1] << 8) | BYTES[i + 2];
        encoded += ALPHABET[triple >>> 18] + ALPHABET[(triple >>> 12) & 63] + ALPHABET[(triple >>> 6) & 63] + ALPHABET[triple & 63];
    }
    return encoded + ALPHABET[BYTES[15] >>> 2] + ALPHABET[(BYTES[15] & 3) << 4];
}

/**
 * Reverses encodeGuid, throwing on anything that isn't exactly 22 base64url chars — the length check
 * is what keeps a truncated segment from decoding to a plausible-looking shorter value. The last
 * char's low 4 bits are padding, ignored as the other implementations ignore them.
 */
export function decodeGuid(encoded) {
    if (encoded.length !== GUID_CHARS) throw new Error(`not an encoded guid: ${encoded}`);

    for (let i = 0, b = 0; i < 20; i += 4, b += 3) {
        const quad = (sextet(encoded, i) << 18) | (sextet(encoded, i + 1) << 12) | (sextet(encoded, i + 2) << 6) | sextet(encoded, i + 3);
        BYTES[b] = quad >>> 16;
        BYTES[b + 1] = quad >>> 8;
        BYTES[b + 2] = quad;
    }
    BYTES[15] = (sextet(encoded, 20) << 2) | (sextet(encoded, 21) >>> 4);

    return toHyphenated(BYTES);
}

function sextet(encoded, index) {
    const code = encoded.charCodeAt(index);
    const value = code < 128 ? SEXTET[code] : -1;
    if (value < 0) throw new Error(`not an encoded guid: ${encoded}`);
    return value;
}

/**
 * A fresh RouteId. Version 7 (time-ordered) to match the Broker's UuidV7 — nothing on the wire parses
 * the version out, but keeping the two the same means ids from either side sort identically in logs.
 */
export function newGuid() {
    const bytes = crypto.getRandomValues(BYTES);
    const timestamp = Date.now();

    // 48-bit big-endian milliseconds, then version 7 and the RFC-4122 variant over the random tail.
    for (let i = 0; i < 6; i++) bytes[i] = (timestamp / 2 ** (8 * (5 - i))) & 0xff;
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;

    return toHyphenated(bytes);
}
