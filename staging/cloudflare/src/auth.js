// Signatures over requests, proofs and envelopes, and the tokens that let a library be created.

import { concat, fromHex, hexOf, refuse, toHex } from "./wire.js";

const text = new TextEncoder();
const REQUEST_LABEL = text.encode("fongo-sync/v1/request\0");
const ENVELOPE_LABEL = text.encode("fongo-sync/v1/envelope\0");
const CREATE_LABEL = text.encode("fongo-sync/v1/create-library\0");
const WRAP_LABEL = text.encode("fongo-sync/v1/wrap-key\0");
/** Has to match `TOKEN_LABEL` in `harness/src/main.rs`. */
const TOKEN_LABEL = text.encode("fongo-sync/staging-test/v1/create\0");
/** The furthest ahead a token may expire, so that a leaked one is of use only briefly. */
export const MAX_TOKEN_SECS = 24 * 3600;

export async function sha256(bytes) {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
}

/** A device's id: the first 16 bytes of the SHA-256 of its key, in hex as all ids are here. */
export async function deviceId(publicKey) {
  return toHex((await sha256(fromHex(publicKey))).subarray(0, 16));
}

function bigEndian64(value) {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, BigInt(value));
  return out;
}

// Ed25519 as strict as ed25519-dalek's `verify_strict`, which the devices use: WebCrypto alone
// accepts keys and signatures of small order, and an envelope that this server accepts and the
// devices refuse would stay in the log for good.

const P = 2n ** 255n - 19n;
const D = 37095705934669439343138083508754565189542113879843219016388785533085940283555n;

/** The y coordinate an encoded point names, undefined unless it is written the one right way. */
function yOf(bytes) {
  const littleEndian = Uint8Array.from(bytes).reverse();
  littleEndian[0] &= 0x7f;
  const y = BigInt(`0x${toHex(littleEndian)}`);
  return y < P ? y : undefined;
}

// The y coordinates of the eight points of small order: 0, 1, -1, and the two of order eight.
export const SMALL_ORDER_Y = new Set([
  0n,
  1n,
  P - 1n,
  2707385501144840649318225287225658788936804267575313519463743609750303402022n,
  P - 2707385501144840649318225287225658788936804267575313519463743609750303402022n,
]);

function isSafePoint(bytes) {
  const y = yOf(bytes);
  return y !== undefined && !SMALL_ORDER_Y.has(y);
}

function power(base, exponent) {
  let result = 1n;
  for (let b = base % P; exponent > 0n; exponent >>= 1n, b = (b * b) % P) {
    if (exponent & 1n) result = (result * b) % P;
  }
  return result;
}

/**
 * Whether `publicKey` (hex) is a point of the curve, and not of small order. A device refuses a
 * whole device list for one key that is none, so such a key must never be stored.
 */
export function isPublicKey(publicKey) {
  const bytes = fromHex(publicKey);
  if (!isSafePoint(bytes)) return false;
  const y = yOf(bytes);
  // On the curve x² = (y² - 1) / (d y² + 1), and a quotient is a square where the product is.
  const square = (y * y) % P;
  return power((square + P - 1n) * (D * square + 1n), (P - 1n) / 2n) === 1n;
}

export async function verify(publicKey, signature, message) {
  const raw = fromHex(publicKey);
  if (!isSafePoint(raw) || !isSafePoint(signature.subarray(0, 32))) return false;
  const key = await crypto.subtle.importKey("raw", raw, "Ed25519", false, ["verify"]);
  return crypto.subtle.verify("Ed25519", key, signature, message);
}

export const verifyEnvelope = (publicKey, { signature, signed }) =>
  verify(publicKey, signature, concat([ENVELOPE_LABEL, signed]));

export const verifyCreateProof = (library, publicKey, recoveryKey, proof) =>
  verify(publicKey, fromHex(proof), concat([CREATE_LABEL, ...[library, publicKey, recoveryKey].map(fromHex)]));

export const verifyWrapProof = (library, publicKey, wrapKey, proof) =>
  verify(publicKey, fromHex(proof), concat([WRAP_LABEL, ...[library, publicKey, wrapKey].map(fromHex)]));

// Requests.

/** The device a request names. The contract checks this header before the others. */
export const namedDevice = (headers) =>
  hexOf(headers.get("x-fongo-device"), 16) ?? refuse("unauthenticated");

/**
 * Checks the other three headers and the timestamp. Hex is taken in either case and kept in
 * lowercase, so that a nonce written in capitals is the same nonce.
 */
export function readSignature(headers, now, skew) {
  const timestamp = headers.get("x-fongo-timestamp") ?? "";
  const nonce = hexOf(headers.get("x-fongo-nonce"), 16);
  const signature = hexOf(headers.get("x-fongo-signature"), 64);
  if (!/^0*[0-9]{1,20}$/.test(timestamp) || !nonce || !signature) refuse("unauthenticated");
  const at = BigInt(timestamp);
  if (at >= 1n << 64n) refuse("unauthenticated");
  return {
    nonce,
    signature: fromHex(signature),
    timestamp: Number(at),
    isStale: at > BigInt(now + skew) || at < BigInt(now - skew),
  };
}

/** Checks a request's signature. `hash` is the SHA-256 of all of its body. */
export async function verifyRequest(publicKey, device, signed, method, target, hash) {
  const [verb, path] = [text.encode(method), text.encode(target)];
  const message = concat([
    REQUEST_LABEL,
    fromHex(device),
    bigEndian64(verb.length),
    verb,
    bigEndian64(path.length),
    path,
    hash,
    bigEndian64(signed.timestamp),
    fromHex(signed.nonce),
  ]);
  if (!(await verify(publicKey, signed.signature, message))) refuse("bad_signature");
}

// Tokens: `<expiry in unix seconds>.<HMAC-SHA256 over a label, the library id and the expiry>`.

/** Whether `token` lets `library` be created now. False for every token without a proper key. */
export async function verifyToken(createKey, library, token, now) {
  const secret = hexOf(createKey, 32);
  const match = /^([1-9][0-9]{0,11})\.([0-9a-f]{64})$/.exec(typeof token === "string" ? token : "");
  if (!secret || !match) return false;
  const expires = Number(match[1]);
  if (expires < now || expires > now + MAX_TOKEN_SECS) return false;
  const algorithm = { name: "HMAC", hash: "SHA-256" };
  const key = await crypto.subtle.importKey("raw", fromHex(secret), algorithm, false, ["verify"]);
  const message = concat([TOKEN_LABEL, fromHex(library), bigEndian64(expires)]);
  return crypto.subtle.verify("HMAC", key, fromHex(match[2]), message);
}
