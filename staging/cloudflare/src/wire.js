// The protocol's paths, messages and byte layouts, as `crates/protocol/src/api` and
// `crates/protocol/src/{envelope,file,wire,hex}.rs` define them. Nothing here touches storage.

/** The longest stored chunk: 4 MiB of ciphertext, a 24-byte nonce and a 16-byte tag. */
export const SEALED_CHUNK_LEN = 4_194_344;
const CHUNK_OVERHEAD = 40;

/** What this server offers. Low on purpose, so that a test reaches the limits cheaply. */
export const LIMITS = {
  protocol_version: 1,
  protocol_versions: [1],
  blobs: true,
  notifications: false,
  skew_secs: 300,
  max_batch_bytes: 1 << 20,
  max_library_bytes: 64 << 20,
  max_devices: 8,
  max_page_batches: 32,
  max_page_bytes: 4 << 20,
  max_blob_bytes: 32 << 20,
  max_query_ids: 64,
  device_removal: true,
  read_have: true,
};
/** Stored file bytes a library may hold, which its status states and the capabilities do not. */
export const ALLOWANCE = { bytes: 128 << 20 };
/**
 * How long a body of each kind may take to arrive, and how much memory the bodies of that kind not
 * yet verified may hold: those of one library, and those of all in this isolate, which has 128 MiB
 * for everything. Each kind has its own, so that chunks held open by a stranger leave room for
 * envelopes, and both for the small requests, such as removing a device. A library's share of
 * chunks is one for each device it may have, and a little over.
 */
export const PATIENCE = {
  tiny: { ms: 10_000, library: 1 << 20, isolate: 2 << 20 },
  small: { ms: 10_000, library: 2 << 20, isolate: 4 << 20 },
  // Which library a create is for is known only once it has arrived.
  create: { ms: 10_000, isolate: 4 << 20 },
  envelope: { ms: 30_000, library: 12 << 20, isolate: 18 << 20 },
  chunk: { ms: 120_000, library: 34 << 20, isolate: 40 << 20 },
};
/**
 * What is read and dropped of a refused request's body, see `discard`: so many bytes, for so long,
 * and no longer than `quietMs` while nothing comes.
 */
export const LEFTOVER = { bytes: 8 << 20, ms: 2_000, quietMs: 250 };
/** The longest JSON body read. The protocol states no limit for one that lists no blob ids. */
const MAX_JSON = 64 << 10;
/**
 * The longest of those with a few fields of fixed size. The longest the client sends adds a device,
 * in under 400 bytes.
 */
const MAX_TINY = 1 << 10;
/** Room for `max_query_ids` ids, as the protocol bounds a body that lists them. */
const MAX_IDS_JSON = 1024 + 67 * LIMITS.max_query_ids;

// Code: [status, message, fallback], from `api/error.rs`.
const ERRORS = {
  malformed_request: [400, "the request body, query or path parameter is malformed"],
  malformed_envelope: [400, "the body is not an envelope"],
  invalid_proof: [400, "the proof does not show possession of the device key"],
  unauthenticated: [401, "request signature headers are missing or malformed"],
  unknown_device: [401, "the signing device is not registered in this library"],
  bad_signature: [401, "the request signature does not verify"],
  stale_request: [401, "the request timestamp is outside the allowed clock skew"],
  replayed_request: [401, "this device already used this request nonce within the clock skew"],
  device_removed: [401, "the signing device was removed from this library"],
  not_entitled: [402, "this library is not entitled to the service"],
  forbidden: [403, "this request is not permitted"],
  device_limit: [403, "the library has as many devices as it may"],
  not_found: [404, "no such endpoint"],
  library_not_found: [404, "no such library"],
  library_deleted: [410, "the server deleted this library's copy", "library_not_found"],
  blob_not_found: [404, "no such blob"],
  method_not_allowed: [405, "method not allowed on this endpoint"],
  library_exists: [409, "a library with this id already exists"],
  blob_incomplete: [409, "the blob does not have all its chunks yet"],
  blob_mismatch: [409, "the blob was begun with another size or chunk count, or holds other chunks"],
  too_large: [413, "the request body is larger than this server accepts"],
  blob_too_large: [413, "the blob is larger than this server accepts"],
  envelope_wrong_library: [422, "the envelope belongs to another library"],
  envelope_wrong_device: [422, "the envelope was not written by the requesting device"],
  envelope_bad_signature: [422, "the envelope signature does not verify"],
  internal: [500, "internal server error"],
  rate_limited: [429, "too many requests; try again later"],
  library_full: [507, "the library has reached its storage limit"],
  quota_exceeded: [507, "the library has exceeded its quota"],
};

/** A request refused with one of the protocol's codes. */
export class Refusal extends Error {
  constructor(code) {
    super(code);
    this.code = code;
  }
}

export function refuse(code) {
  throw new Refusal(code);
}

/** Every answer names the environment, so that a client can tell this server from a real one. */
export const ENVIRONMENT = "staging-test";

function respond(status, body, type) {
  const headers = { "cache-control": "no-store, no-transform", "x-fongo-environment": ENVIRONMENT };
  if (type) headers["content-type"] = type;
  return new Response(body, { status, headers });
}

export const json = (status, value) => respond(status, JSON.stringify(value), "application/json");
export const binary = (bytes) => respond(200, bytes, "application/octet-stream");
export const noContent = () => respond(204, null);

/** The answer to anything thrown. What is not a refusal is logged by its message alone. */
export function answerTo(error) {
  let code = "internal";
  if (error instanceof Refusal) code = error.code;
  else console.error("internal error:", error?.message);
  const [status, message, fallback] = ERRORS[code];
  return json(status, fallback ? { code, message, fallback } : { code, message });
}

// Hex.

export function toHex(bytes) {
  let out = "";
  for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
  return out;
}

export function fromHex(text) {
  const out = new Uint8Array(text.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(text.slice(2 * i, 2 * i + 2), 16);
  return out;
}

/** `text` in lowercase if it is hex of `bytes` bytes, in either case; else undefined. */
export function hexOf(text, bytes) {
  if (typeof text !== "string" || text.length !== 2 * bytes) return undefined;
  return /^[0-9a-fA-F]*$/.test(text) ? text.toLowerCase() : undefined;
}

const lowerHexOf = (text, bytes) => (hexOf(text, bytes) === text ? text : undefined);

// Routes.

const U64_MAX = (1n << 64n) - 1n;

/** A u64 in decimal without sign or leading zero, as a BigInt; else undefined. */
function decimal(text) {
  if (!/^(0|[1-9][0-9]{0,19})$/.test(text)) return undefined;
  const value = BigInt(text);
  return value <= U64_MAX ? value : undefined;
}

// Name: the methods served, and the longest body read. `notifications` is known and not served.
const CLAIMING = LIMITS.max_batch_bytes + 10 + 32 * LIMITS.max_query_ids;
export const ROUTES = {
  capabilities: { GET: 0 },
  libraries: { POST: MAX_JSON },
  devices: { GET: 0, POST: MAX_TINY },
  "devices/remove": { POST: MAX_TINY },
  batches: { GET: 0, POST: LIMITS.max_batch_bytes },
  "batches/claiming": { POST: CLAIMING },
  notifications: null,
  settled: { POST: MAX_TINY },
  status: { GET: 0 },
  entitlement: { POST: MAX_JSON },
  "blobs/query": { POST: MAX_IDS_JSON },
  "blobs/claim": { POST: MAX_IDS_JSON },
  "blobs/retire": { POST: MAX_IDS_JSON },
  blob: { GET: 0, POST: MAX_TINY },
  "blob/chunk": { GET: 0, POST: SEALED_CHUNK_LEN },
  "blob/complete": { POST: MAX_TINY },
  "blob/whole": { POST: SEALED_CHUNK_LEN },
};

const LIBRARY_ROUTE = new RegExp(
  "^/v1/libraries/([0-9a-f]{32})/(?:" +
    "(devices|devices/remove|batches|batches/claiming|notifications|settled|status|entitlement" +
    "|blobs/query|blobs/claim|blobs/retire)" +
    "|blobs/([0-9a-f]{64})(?:/(complete|whole)|/chunks/([0-9]+))?)$",
);

/** The request target as signed: all of the URL after its origin. */
export function targetOf(url) {
  return url.slice(url.indexOf("/", url.indexOf("//") + 2));
}

/** Splits a target into its route, what the route names, and its query; undefined if none. */
export function parseTarget(target) {
  const mark = target.indexOf("?");
  const path = mark < 0 ? target : target.slice(0, mark);
  const query = mark < 0 ? "" : target.slice(mark + 1);
  if (path === "/v1/capabilities") return { name: "capabilities", query };
  if (path === "/v1/libraries") return { name: "libraries", query };
  const match = LIBRARY_ROUTE.exec(path);
  if (!match) return undefined;
  const [, library, name, blob, action, index] = match;
  if (name) return { name, library, query };
  if (action) return { name: `blob/${action}`, library, blob, query };
  if (index === undefined) return { name: "blob", library, blob, query };
  const n = decimal(index);
  return n === undefined ? undefined : { name: "blob/chunk", library, blob, n, query };
}

/** The longest body `method` may send to `route`, or a refusal where it is not served. */
export function longestBody(route, method) {
  const methods = ROUTES[route.name] ?? refuse("not_found");
  return Object.hasOwn(methods, method) ? methods[method] : refuse("method_not_allowed");
}

/**
 * `after=N`, `after=N&limit=M` or `after=N&limit=M&have=X`, exactly. X is the SHA-256 of the envelope
 * the reader holds as number N, which is at least 1 then; without one `have` is undefined.
 */
export function parseReadQuery(query) {
  const form = /^after=([0-9]+)(?:&limit=([0-9]+)(?:&have=([0-9a-f]{64}))?)?$/;
  const [, from, most, have] = form.exec(query) ?? refuse("malformed_request");
  const after = decimal(from) ?? refuse("malformed_request");
  if (most === undefined) return { after, limit: LIMITS.max_page_batches, have };
  const limit = decimal(most);
  if (!limit || limit > 0xffff_ffffn) refuse("malformed_request");
  if (have && after === 0n) refuse("malformed_request");
  return { after, limit: Math.min(Number(limit), LIMITS.max_page_batches), have };
}

// Bodies.

/** The kind of body that is at most `longest` bytes, of those in `PATIENCE`. */
export function kindOf(longest) {
  if (longest <= MAX_TINY) return "tiny";
  if (longest <= MAX_JSON) return "small";
  return longest <= CLAIMING ? "envelope" : "chunk";
}

/** The most memory taken at a time. */
const BLOCK = 64 << 10;

/**
 * Reads the whole body, refusing it as soon as it is known to pass `max` bytes, and giving up on
 * one not there in `ms` or that has to give way. `claim` (see memory.js) is told of memory before it
 * is taken, and may refuse it; the caller releases it. The parts are joined as they come, since many
 * small ones would take far more than their bytes.
 */
export async function readBody(request, max, { ms }, claim) {
  if (Number(request.headers.get("content-length") ?? 0) > max) refuse("too_large");
  if (!request.body) return new Uint8Array();
  const reader = request.body.getReader();
  let isOver = false;
  const readAll = async () => {
    const blocks = [];
    let [length, room] = [0, new Uint8Array()];
    for (;;) {
      const { done, value } = await reader.read();
      if (isOver) return undefined;
      if (done) break;
      if (length + value.length > max) refuse("too_large");
      for (let part = value; part.length > 0; ) {
        if (room.length === 0) {
          const size = Math.min(BLOCK, max - length, Math.max(length, 1024));
          claim.take(size);
          blocks.push((room = new Uint8Array(size)));
        }
        const fitting = part.subarray(0, room.length);
        room.set(fitting);
        room = room.subarray(fitting.length);
        part = part.subarray(fitting.length);
        length += fitting.length;
      }
    }
    claim.arrived();
    return (blocks.length === 1 ? blocks[0] : concat(blocks)).subarray(0, length);
  };
  let timer;
  const gaveUp = new Promise((_, reject) => {
    claim.onDrop = () => reject(new Refusal("rate_limited"));
    timer = setTimeout(claim.onDrop, ms);
  });
  try {
    return await Promise.race([readAll(), gaveUp]);
  } catch (error) {
    reader.cancel().catch(() => {});
    throw error;
  } finally {
    isOver = true;
    clearTimeout(timer);
  }
}

/**
 * Reads and drops the body of a request refused before any of it was read, within `LEFTOVER`. While
 * the Worker still passes a body on, an early answer of the object breaks that off with an error
 * nothing can catch, and behind Wrangler's development proxy the sender may get no answer at all.
 */
export async function discard(request) {
  if (!request.body || request.body.locked) return;
  const reader = request.body.getReader();
  const stop = () => void reader.cancel().catch(() => {});
  const late = setTimeout(stop, LEFTOVER.ms);
  let quiet;
  try {
    for (let seen = 0; seen <= LEFTOVER.bytes; ) {
      quiet = setTimeout(stop, LEFTOVER.quietMs);
      const { done, value } = await reader.read();
      clearTimeout(quiet);
      if (done) return;
      seen += value.length;
    }
    stop();
  } catch {
    // The sender is gone.
  } finally {
    clearTimeout(quiet);
    clearTimeout(late);
  }
}

export function concat(parts) {
  const out = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
  let at = 0;
  for (const part of parts) {
    out.set(part, at);
    at += part.length;
  }
  return out;
}

export function parseJson(bytes) {
  let value;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes));
  } catch {
    refuse("malformed_request");
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) refuse("malformed_request");
  return value;
}

/** A required hex field, in lowercase. */
export const hexField = (value, bytes) => hexOf(value, bytes) ?? refuse("malformed_request");

/** An optional hex field: null where it is absent or null. */
export const optionalHex = (value, bytes) => (value == null ? null : hexField(value, bytes));

/** A digest, which the protocol takes in lowercase only. */
export const digestField = (value) => lowerHexOf(value, 32) ?? refuse("malformed_request");

/** A position in the log. One past 2^53 is past any head, and compares so. */
export function positionField(value) {
  return Number.isInteger(value) && value >= 0 ? value : refuse("malformed_request");
}

/** The distinct blob ids of a list, at most `max_query_ids`. */
export function distinctIds(ids) {
  if (!Array.isArray(ids)) refuse("malformed_request");
  const distinct = [...new Set(ids.map(digestField))];
  return distinct.length > LIMITS.max_query_ids ? refuse("malformed_request") : distinct;
}

/** A blob's shape, or a refusal where no file is stored so. */
export function blobInfo({ size, chunks }) {
  const info = { size: positionField(size), chunks: positionField(chunks) };
  return chunkLength(info, 0n) === undefined ? refuse("malformed_request") : info;
}

/** The stored length of chunk `n` (a BigInt), undefined for no such chunk or no valid shape. */
export function chunkLength({ size, chunks }, n) {
  const full = BigInt(SEALED_CHUNK_LEN);
  const [bytes, count, over] = [BigInt(size), BigInt(chunks), BigInt(CHUNK_OVERHEAD)];
  if (count < 1n || n >= count) return undefined;
  const last = bytes - (count - 1n) * full;
  if (last < (count === 1n ? over : over + 1n) || last > full) return undefined;
  if (!isPadded(bytes - count * over)) return undefined;
  return n === count - 1n ? Number(last) : SEALED_CHUNK_LEN;
}

/** Whether `length` is its own Padmé padding. */
function isPadded(length) {
  if (length < 2n) return true;
  const exponent = length.toString(2).length - 1;
  const kept = exponent.toString(2).length;
  return (length & ((1n << BigInt(exponent - kept)) - 1n)) === 0n;
}

/** Reads a LEB128 length at `at`: [value, next position], or undefined unless minimal and safe. */
function varint(bytes, at) {
  let value = 0;
  for (let i = 0; i < 7 && at + i < bytes.length; i++) {
    const byte = bytes[at + i];
    value += (byte & 0x7f) * 2 ** (7 * i);
    if (byte < 0x80) return i > 0 && byte === 0 ? undefined : [value, at + i + 1];
  }
  return undefined;
}

function encodeVarint(value) {
  const out = [];
  for (; value >= 0x80; value = Math.floor(value / 128)) out.push((value % 128) | 0x80);
  return Uint8Array.from([...out, value]);
}

/** What the server reads of an envelope, or undefined where the bytes are not one. */
export function decodeEnvelope(bytes) {
  const header = 1 + 16 + 16 + 4 + 24;
  if (bytes[0] !== 1) return undefined;
  const length = varint(bytes, header);
  if (!length || length[1] + length[0] + 64 !== bytes.length) return undefined;
  return {
    library: toHex(bytes.subarray(1, 17)),
    device: toHex(bytes.subarray(17, 33)),
    signed: bytes.subarray(0, -64),
    signature: bytes.subarray(-64),
  };
}

/** A claiming append's distinct ids and its envelope. */
export function decodeClaiming(bytes) {
  const [count, start] = varint(bytes, 0) ?? refuse("malformed_request");
  const end = start + 32 * count;
  if (end > bytes.length) refuse("malformed_request");
  const envelope = bytes.subarray(end);
  if (!decodeEnvelope(envelope)) refuse("malformed_request");
  const ids = new Set();
  for (let at = start; at < end; at += 32) ids.add(toHex(bytes.subarray(at, at + 32)));
  return ids.size > LIMITS.max_query_ids ? refuse("malformed_request") : { ids: [...ids], envelope };
}

/**
 * A page of the log: format 1, whether more follow and whether the envelope the reader named is the
 * one stored, then each envelope with its number.
 */
export function encodePage(batches, more, matched = false) {
  const flags = (more ? 1 : 0) | (matched ? 2 : 0);
  const parts = [Uint8Array.of(1, flags), encodeVarint(batches.length)];
  for (const { seq, envelope } of batches) {
    const number = new Uint8Array(8);
    new DataView(number.buffer).setBigUint64(0, BigInt(seq));
    parts.push(number, encodeVarint(envelope.length), envelope);
  }
  return concat(parts);
}
