// One library: a Durable Object that holds everything whose order or freshness matters. The bodies
// of envelopes and chunks are in R2 or in this object too, see bodies.js.
//
// The rule that keeps it right: other requests run whenever one awaits, so nothing read before an
// `await` is trusted after it. Every request hashes, verifies and stores bodies first, and then
// decides and writes in one `transactionSync`, which checks again whatever it depends on. A body
// gets a key of its own and is stored before the row that names it, or with it, so a stop at any
// point leaves at most an R2 object that nothing names, never a number without its envelope.

import { DurableObject } from "cloudflare:workers";
import {
  deviceId,
  isPublicKey,
  namedDevice,
  readSignature,
  sha256,
  verifyCreateProof,
  verifyEnvelope,
  verifyRequest,
  verifyToken,
  verifyWrapProof,
} from "./auth.js";
import { bodiesIn, storeFor } from "./bodies.js";
import { Claim, ISOLATE, sharesOf } from "./memory.js";
import {
  ALLOWANCE,
  LIMITS,
  PATIENCE,
  answerTo,
  binary,
  blobInfo,
  chunkLength,
  concat,
  decodeClaiming,
  decodeEnvelope,
  digestField,
  discard,
  distinctIds,
  encodePage,
  fromHex,
  hexField,
  json,
  kindOf,
  longestBody,
  noContent,
  optionalHex,
  parseJson,
  parseReadQuery,
  parseTarget,
  positionField,
  readBody,
  refuse,
  targetOf,
  toHex,
} from "./wire.js";

const DAY = 86_400_000;
const PURGE_NONCES_MS = 300_000;
/**
 * How much longer than needed a nonce is kept. The clock may be set back after a purge, and a
 * request too old before it would then be young enough again, with nothing left to refuse it.
 */
const SPARE_SECS = 3600;
/** How many nonces of refused creates are remembered, see `#admitCreate`. */
const MAX_REFUSED_CREATES = 1000;

const TABLES = ["devices", "nonces", "log", "blobs", "chunks", "claims", "retirements", "bodies"];
const SCHEMA = `
CREATE TABLE devices (
  position INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, public_key TEXT NOT NULL,
  recovery INTEGER NOT NULL, wrap_key TEXT, wrap_proof TEXT, member_proof TEXT,
  removed INTEGER NOT NULL DEFAULT 0, last_seen INTEGER, settled INTEGER NOT NULL DEFAULT 0);
CREATE TABLE nonces (
  device TEXT NOT NULL, nonce TEXT NOT NULL, expires INTEGER NOT NULL,
  PRIMARY KEY (device, nonce)) WITHOUT ROWID;
CREATE TABLE log (
  seq INTEGER PRIMARY KEY, hash TEXT NOT NULL UNIQUE, size INTEGER NOT NULL, object TEXT NOT NULL);
CREATE TABLE blobs (
  id TEXT PRIMARY KEY, size INTEGER NOT NULL, chunks INTEGER NOT NULL,
  complete INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
CREATE TABLE chunks (
  blob TEXT NOT NULL, n INTEGER NOT NULL, sha256 TEXT NOT NULL, size INTEGER NOT NULL,
  object TEXT NOT NULL, PRIMARY KEY (blob, n)) WITHOUT ROWID;
CREATE TABLE claims (blob TEXT PRIMARY KEY, seq INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE retirements (
  blob TEXT NOT NULL, through INTEGER NOT NULL, arrived INTEGER NOT NULL,
  PRIMARY KEY (blob, through)) WITHOUT ROWID;
CREATE TABLE bodies (
  key TEXT NOT NULL, part INTEGER NOT NULL, bytes BLOB NOT NULL, PRIMARY KEY (key, part));
`;

const nowSecs = () => Math.floor(Date.now() / 1000);

/** Days a test library lives: `LIBRARY_TTL_DAYS`, from 1 to 30, else 7. */
function lifetime(env) {
  const days = Number(env.LIBRARY_TTL_DAYS);
  return (Number.isInteger(days) && days >= 1 && days <= 30 ? days : 7) * DAY;
}

export class Library extends DurableObject {
  #refusedCreates = new Map();
  #purgeNoncesAt = 0;
  #shares = sharesOf("library");

  async fetch(request) {
    try {
      return await this.#serve(request);
    } catch (error) {
      await discard(request);
      return answerTo(error);
    }
  }

  // Storage.

  #rows(query, ...values) {
    return this.ctx.storage.sql.exec(query, ...values).toArray();
  }

  /**
   * What is counted of the library: `{ id, store, expires, deleted, head, logBytes, blobBytes }`,
   * or undefined for one never created. It is read without making a table, so that asking after ids
   * nobody created stores nothing.
   */
  #state() {
    return this.ctx.storage.kv.get("library");
  }

  #update(changes) {
    this.ctx.storage.kv.put("library", { ...this.#state(), ...changes });
  }

  /** The library, or the refusal every route of one that is gone gives. */
  #living() {
    const state = this.#state() ?? refuse("library_not_found");
    return isOver(state) ? refuse("library_deleted") : state;
  }

  /**
   * Whether the library's time is up, whether or not its alarm has run. An alarm can be lost, for
   * example while a spending limit holds it, so one is set again if it was.
   */
  async #isOver() {
    const state = this.#state();
    if (!state || !isOver(state)) return false;
    try {
      if (!state.isCleared && (await this.ctx.storage.getAlarm()) === null) {
        await this.ctx.storage.setAlarm(Date.now());
      }
    } catch (error) {
      console.error("setting a lost alarm again failed:", error?.message);
    }
    return true;
  }

  #device(id) {
    return this.#rows("SELECT * FROM devices WHERE id = ?", id)[0];
  }

  /**
   * Runs `step` in one transaction, in which the library still lives and the sender is still a
   * device. What it throws undoes all of it.
   */
  #commit(sender, step) {
    return this.ctx.storage.transactionSync(() => {
      const state = this.#living();
      if (this.#device(sender.id).removed) refuse("device_removed");
      return step(state);
    });
  }

  #bodies({ store }) {
    return bodiesIn(store, this.env, this.ctx.storage);
  }

  /**
   * Stores `bytes` under a new key and runs `step(key)` as `#commit` does. `step` answers
   * `{ value, unused }`, where `unused` is the key of a body no row names any longer. An R2 object
   * that is not deleted here, because the server stopped, goes with the library.
   */
  async #storeAndCommit(sender, kind, bytes, hash, step) {
    const library = this.#living();
    const bodies = this.#bodies(library);
    const key = `${library.id}/${kind}/${toHex(hash)}-${crypto.randomUUID()}`;
    await bodies.stage(key, bytes, hash);
    let done;
    try {
      done = this.#commit(sender, (state) => {
        bodies.insert(key, bytes);
        const outcome = step(key, state);
        if (outcome.unused) bodies.remove(outcome.unused);
        return outcome;
      });
    } catch (error) {
      await bodies.discard(key);
      throw error;
    }
    if (done.unused) await bodies.discard(done.unused);
    return done.value;
  }

  /** The body a row names, or undefined where the store has lost it or a part of it. */
  async #find({ object, size }) {
    const bytes = await this.#bodies(this.#living()).load(object);
    if (bytes?.length === size) return bytes;
    // The end of the library deletes them too, and that is no loss.
    this.#living();
    return undefined;
  }

  async #load(row) {
    return (await this.#find(row)) ?? bodyLost();
  }

  // Checking a request, in the order of docs/self-hosting.md.

  async #serve(request) {
    const target = targetOf(request.url);
    const route = parseTarget(target) ?? refuse("not_found");
    if (route.name === "libraries") return this.#create(request, target);

    if (await this.#isOver()) refuse("library_deleted");
    const longest = longestBody(route, request.method);
    const id = namedDevice(request.headers);
    this.#living();
    const { public_key: key } = this.#device(id) ?? refuse("unknown_device");
    const signed = readSignature(request.headers, nowSecs(), LIMITS.skew_secs);
    if (signed.isStale) refuse("stale_request");
    const { body, hash } = await this.#readVerified(request, longest, (hash) =>
      verifyRequest(key, id, signed, request.method, target, hash),
    );
    const sender = this.#admit(id, signed);
    if (sender.recovery && route.name !== "devices") refuse("forbidden");

    switch (`${request.method} ${route.name}`) {
      case "GET devices":
        return this.#listed(200);
      case "POST devices":
        return this.#addDevice(sender, parseJson(body));
      case "POST devices/remove":
        return this.#removeDevice(sender, parseJson(body));
      case "POST batches":
        return this.#append(sender, body, hash, []);
      case "POST batches/claiming": {
        const { ids, envelope } = decodeClaiming(body);
        return this.#append(sender, envelope, await sha256(envelope), ids);
      }
      case "GET batches":
        return this.#page(parseReadQuery(route.query));
      case "POST settled":
        return this.#settle(sender, parseJson(body));
      case "GET status":
        return this.#status();
      case "POST entitlement":
        return this.#present(parseJson(body));
      case "POST blobs/query":
        return json(200, { complete: this.#ofIds(distinctIds(parseJson(body).ids), true) });
      case "POST blobs/claim":
        return this.#claim(sender, distinctIds(parseJson(body).ids));
      case "POST blobs/retire":
        return this.#retire(sender, parseJson(body));
      case "POST blob":
        return this.#begin(sender, route.blob, blobInfo(parseJson(body)));
      case "GET blob":
        return json(200, shape(this.#completeBlob(route.blob)));
      case "POST blob/chunk":
        return this.#putChunk(sender, route, body, hash);
      case "GET blob/chunk":
        return this.#getChunk(route);
      case "POST blob/complete":
        return this.#complete(sender, route.blob, digestField(parseJson(body).digest));
      case "POST blob/whole":
        return this.#whole(sender, route.blob, body, hash);
    }
    throw new Error("a served route has no handler");
  }

  /**
   * Reads a body, and its hash, that `verify` accepts. Until then it may be from anyone who has
   * seen the ids of a library and a device, so all such bodies of a kind together may take only so
   * much of the memory there is.
   */
  async #readVerified(request, longest, verify) {
    const kind = kindOf(longest);
    const claim = new Claim(this.#shares[kind], ISOLATE[kind]);
    try {
      const body = await readBody(request, longest, PATIENCE[kind], claim);
      // Hashing is the dearest thing done to a chunk, so its hash is worked out once.
      const hash = await sha256(body);
      await verify(hash);
      return { body, hash };
    } finally {
      claim.release();
    }
  }

  /**
   * Uses up the nonce of a request whose signature verified, and gives its sender. A nonce is kept
   * until its request is too old to be accepted, up to twice the skew after it arrived, and
   * `SPARE_SECS` more. Returns the refusal out of the transaction rather than throw it there, which
   * would forget the nonce.
   */
  #admit(id, { nonce, timestamp }) {
    const now = nowSecs();
    // It may have grown too old while its body arrived, and its nonce be forgotten by now: without
    // this it could be sent again by sending its body slowly.
    if (timestamp + LIMITS.skew_secs < now) refuse("stale_request");
    const outcome = this.ctx.storage.transactionSync(() => {
      this.#living();
      if (Date.now() >= this.#purgeNoncesAt) {
        this.#rows("DELETE FROM nonces WHERE expires < ?", now - SPARE_SECS);
        this.#purgeNoncesAt = Date.now() + PURGE_NONCES_MS;
      }
      if (!this.#useNonce(id, nonce, timestamp)) return "replayed_request";
      const device = this.#device(id);
      if (device.removed) return "device_removed";
      const hour = now - (now % 3600);
      if (device.last_seen !== hour) {
        this.#rows("UPDATE devices SET last_seen = ? WHERE id = ?", hour, id);
      }
      return device;
    });
    return typeof outcome === "string" ? refuse(outcome) : outcome;
  }

  #useNonce(device, nonce, timestamp) {
    const used = this.#rows("SELECT 1 FROM nonces WHERE device = ? AND nonce = ?", device, nonce);
    if (used.length > 0) return false;
    const expires = timestamp + LIMITS.skew_secs;
    this.#rows("INSERT INTO nonces VALUES (?, ?, ?)", device, nonce, expires);
    return true;
  }

  // Creating and ending the library.

  async #create(request, target) {
    // It is refused below like any create of an id that is taken.
    await this.#isOver();
    const claim = new Claim(ISOLATE.create);
    try {
      const longest = longestBody({ name: "libraries" }, request.method);
      const body = await readBody(request, longest, PATIENCE.create, claim);
      return await this.#createFrom(body, request, target);
    } finally {
      claim.release();
    }
  }

  async #createFrom(body, request, target) {
    const create = parseJson(body);
    const id = hexField(create.library, 16);
    const publicKey = publicKeyField(create.device_key);
    const recoveryKey = publicKeyField(create.recovery_key);
    const proof = hexField(create.proof, 64);
    const member = memberFields(create);
    if (create.entitlement != null && typeof create.entitlement !== "string") refuse("malformed_request");

    const { headers } = request;
    const device = namedDevice(headers);
    const signed = readSignature(headers, nowSecs(), LIMITS.skew_secs);
    if (device !== (await deviceId(publicKey))) refuse("bad_signature");
    if (signed.isStale) refuse("stale_request");
    await verifyRequest(publicKey, device, signed, request.method, target, await sha256(body));
    this.#admitCreate(device, signed);
    if (!(await verifyCreateProof(id, publicKey, recoveryKey, proof))) refuse("invalid_proof");
    await checkWrapProof(id, publicKey, member);
    if (publicKey === recoveryKey) refuse("malformed_request");
    const entitled = await verifyToken(this.env.STAGING_CREATE_KEY, id, create.entitlement, nowSecs());
    const recovery = await deviceId(recoveryKey);

    const now = nowSecs();
    const expires = Date.now() + lifetime(this.env);
    const store = storeFor(this.env);
    // Asked before the transaction too, so that a stranger's create does not even begin one.
    if (!this.#state() && !entitled) refuse("not_entitled");
    this.ctx.storage.transactionSync(() => {
      if (this.#state()) refuse("library_exists");
      this.ctx.storage.sql.exec(SCHEMA);
      this.ctx.storage.kv.put("library", { id, store, expires, deleted: false, head: 0, logBytes: 0, blobBytes: 0 });
      this.#insertDevice(device, publicKey, member, { lastSeen: now - (now % 3600) });
      this.#insertDevice(recovery, recoveryKey, memberFields({}), { isRecovery: true });
      this.#useNonce(device, signed.nonce, signed.timestamp);
    });
    // With no `await` since the transaction, the alarm is stored with it or neither is.
    await this.ctx.storage.setAlarm(expires);
    return this.#listed(201);
  }

  /**
   * Uses up a create's nonce. Anyone can sign a create, so unless the library lists the key its
   * nonce is kept in memory alone, and a stranger cannot make the server store anything. Where
   * the object is evicted in between, a create refused before is judged afresh, not answered
   * `replayed_request`; it had no effect to repeat.
   */
  #admitCreate(device, { nonce, timestamp }) {
    const state = this.#state();
    const mark = `${device}/${nonce}`;
    if (this.#refusedCreates.has(mark)) refuse("replayed_request");
    if (state && !isOver(state) && this.#device(device)) {
      if (!this.#useNonce(device, nonce, timestamp)) refuse("replayed_request");
      return;
    }
    if (this.#refusedCreates.size >= MAX_REFUSED_CREATES) this.#refusedCreates.clear();
    this.#refusedCreates.set(mark, true);
  }

  /**
   * Ends the library once its time is up: everything it stored goes, and only the note that its id
   * was used stays, for good. It may run again after a failure.
   */
  async alarm() {
    const state = this.#state();
    if (!state || state.isCleared) return;
    try {
      if (!state.deleted) {
        this.ctx.storage.transactionSync(() => {
          // A library made before a table was added to the schema has to end too.
          for (const table of TABLES) this.#rows(`DROP TABLE IF EXISTS ${table}`);
          this.ctx.storage.kv.put("library", { id: state.id, store: state.store, deleted: true });
        });
      }
      await this.#bodies(state).clear(state.id);
      this.#update({ isCleared: true });
    } catch (error) {
      // The platform tries an alarm that throws only a few times, so set another instead.
      console.error("ending a library failed:", error?.message);
      await this.ctx.storage.setAlarm(Date.now() + DAY / 24);
    }
  }

  // Devices.

  #listed(status) {
    const devices = this.#rows("SELECT * FROM devices ORDER BY position").map((row) => ({
      public_key: row.public_key,
      recovery: row.recovery === 1,
      ...(row.wrap_key && { wrap_key: row.wrap_key, wrap_proof: row.wrap_proof }),
      ...(row.member_proof && { member_proof: row.member_proof }),
      ...(row.removed && { removed: true }),
      ...(row.last_seen !== null && { last_seen: row.last_seen }),
    }));
    return json(status, { devices });
  }

  #insertDevice(id, publicKey, member, { isRecovery = false, lastSeen = null } = {}) {
    this.#rows(
      `INSERT INTO devices (id, public_key, recovery, wrap_key, wrap_proof, member_proof, last_seen)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      ...[id, publicKey, isRecovery ? 1 : 0, member.wrapKey, member.wrapProof, member.proof, lastSeen],
    );
  }

  async #addDevice(sender, add) {
    const publicKey = publicKeyField(add.device_key);
    const member = memberFields(add);
    await checkWrapProof(this.#living().id, publicKey, member);
    const id = await deviceId(publicKey);
    const status = this.#commit(sender, () => {
      const listed = this.#device(id);
      if (listed && !listed.removed) return 200;
      const [{ live }] = this.#rows("SELECT count(*) AS live FROM devices WHERE NOT removed AND NOT recovery");
      if (live >= LIMITS.max_devices) refuse("device_limit");
      if (listed) {
        this.#rows(
          `UPDATE devices SET removed = 0, wrap_key = ?, wrap_proof = ?, member_proof = ?,
           last_seen = NULL WHERE id = ?`,
          ...[member.wrapKey, member.wrapProof, member.proof, id],
        );
      } else {
        this.#insertDevice(id, publicKey, member);
      }
      return 201;
    });
    return this.#listed(status);
  }

  #removeDevice(sender, { device }) {
    const id = hexField(device, 16);
    this.#commit(sender, () => {
      if (this.#device(id)?.recovery) refuse("forbidden");
      this.#rows("UPDATE devices SET removed = 1 WHERE id = ?", id);
    });
    return this.#listed(200);
  }

  // The log.

  async #append(sender, bytes, hash, ids) {
    if (bytes.length > LIMITS.max_batch_bytes) refuse("too_large");
    const envelope = decodeEnvelope(bytes) ?? refuse("malformed_envelope");
    if (envelope.device !== sender.id) refuse("envelope_wrong_device");
    if (!(await verifyEnvelope(sender.public_key, envelope))) refuse("envelope_bad_signature");
    if (envelope.library !== this.#living().id) refuse("envelope_wrong_library");

    const held = () => this.#rows("SELECT seq, size, object FROM log WHERE hash = ?", toHex(hash))[0];
    const answerHeld = (state, { seq }) => {
      this.#recordClaims(ids, state.head);
      return seq;
    };
    const checkRoom = (state) => {
      if (state.logBytes + bytes.length > LIMITS.max_library_bytes) refuse("library_full");
    };

    // The log only grows, so an envelope found here is still held in the transaction.
    const known = held();
    let lost;
    if (known) {
      const size = await this.#bodies(this.#living()).size(known.object);
      if (size === known.size) {
        return json(200, { seq: this.#commit(sender, (state) => answerHeld(state, held())) });
      }
      // These are the very bytes that were numbered, as their hash says, so the log is whole again
      // once they are stored. Nothing makes a device send them, though: it does so only where the
      // answer to its append was lost, and it reads the log first, which fails at this envelope.
      lost = known.object;
    } else {
      checkRoom(this.#living());
    }
    const seq = await this.#storeAndCommit(sender, "log", bytes, hash, (object, state) => {
      const copy = held();
      if (copy && copy.object === lost) {
        this.#rows("UPDATE log SET object = ? WHERE seq = ?", object, copy.seq);
        return { value: answerHeld(state, copy), unused: lost };
      }
      if (copy) return { value: answerHeld(state, copy), unused: object };
      checkRoom(state);
      const next = state.head + 1;
      this.#rows("INSERT INTO log VALUES (?, ?, ?, ?)", next, toHex(hash), bytes.length, object);
      this.#update({ head: next, logBytes: state.logBytes + bytes.length });
      this.#recordClaims(ids, next);
      return { value: next };
    });
    return json(200, { seq });
  }

  /**
   * The page after `after`. Where the reader names the hash of the envelope it holds there, that is
   * compared with the one worked out when the envelope was appended, so no body is read for it; if
   * they differ, or the log ends before it, the page is the one after `after - 1`.
   *
   * A page ends before an envelope whose body is lost, and says that more follow, so the reader gets
   * what comes before it and is refused when it asks for that one. Never a page that passes over
   * it: the reader would take a gap for lost data.
   */
  async #page({ after, limit, have }) {
    // Nothing awaits before the rows are read, so what is compared and the page are of one log.
    const { head } = this.#living();
    const matched = have !== undefined && this.#hashAt(Number(after)) === have;
    const start = have === undefined || matched ? after : after - 1n;
    if (start >= BigInt(head)) return binary(encodePage([], false, matched));
    const rows = this.#rows(
      "SELECT seq, size, object FROM log WHERE seq > ? ORDER BY seq LIMIT ?",
      ...[Number(start), limit],
    );
    let bytes = 0;
    const over = rows.findIndex((row, i) => (bytes += row.size) > LIMITS.max_page_bytes && i > 0);
    const page = over < 0 ? rows : rows.slice(0, over);
    // Each is read to its end as it arrives: only a few reads may be open at a time.
    const batches = await Promise.all(
      page.map(async (row) => ({ seq: row.seq, envelope: await this.#find(row) })),
    );
    const lost = batches.findIndex(({ envelope }) => !envelope);
    if (lost === 0) bodyLost();
    const whole = lost < 0 ? batches : batches.slice(0, lost);
    return binary(encodePage(whole, whole.at(-1).seq < head, matched));
  }

  #hashAt(seq) {
    return this.#rows("SELECT hash FROM log WHERE seq = ?", seq)[0]?.hash;
  }

  // What a device says of files: claims, retirements and how far it has settled. This server
  // deletes no file before its library ends, so it only records them.

  #recordClaims(ids, seq) {
    for (const id of ids) {
      this.#rows(
        "INSERT INTO claims VALUES (?, ?) ON CONFLICT DO UPDATE SET seq = max(seq, excluded.seq)",
        ...[id, seq],
      );
    }
  }

  /** Those of `ids` that are complete here, or those that are not. */
  #ofIds(ids, complete) {
    return ids.filter((id) => (this.#blob(id)?.complete === 1) === complete);
  }

  #claim(sender, ids) {
    const missing = this.#commit(sender, ({ head }) => {
      this.#recordClaims(ids, head);
      return this.#ofIds(ids, false);
    });
    return json(200, { missing });
  }

  #retire(sender, { through, ids }) {
    const position = positionField(through);
    const distinct = distinctIds(ids);
    this.#commit(sender, ({ head }) => {
      if (position > head) refuse("malformed_request");
      for (const id of this.#ofIds(distinct, true)) {
        const claimed = this.#rows("SELECT seq FROM claims WHERE blob = ?", id)[0]?.seq ?? 0;
        this.#rows("DELETE FROM retirements WHERE blob = ? AND through <= ?", id, claimed);
        const [{ kept }] = this.#rows("SELECT count(*) AS kept FROM retirements WHERE blob = ?", id);
        if (position <= claimed || kept >= 4) continue;
        // One sent again keeps the time it first arrived.
        this.#rows("INSERT OR IGNORE INTO retirements VALUES (?, ?, ?)", id, position, nowSecs());
      }
    });
    return noContent();
  }

  #settle(sender, { seq }) {
    const position = positionField(seq);
    this.#commit(sender, ({ head }) => {
      if (position > head) refuse("malformed_request");
      this.#rows("UPDATE devices SET settled = max(settled, ?) WHERE id = ?", position, sender.id);
    });
    return noContent();
  }

  #status() {
    const { blobBytes } = this.#living();
    return json(200, { entitled: true, used_bytes: blobBytes, allowance_bytes: ALLOWANCE.bytes });
  }

  async #present({ entitlement }) {
    if (typeof entitlement !== "string") refuse("malformed_request");
    const { id } = this.#living();
    const taken = await verifyToken(this.env.STAGING_CREATE_KEY, id, entitlement, nowSecs());
    return taken ? this.#status() : refuse("not_entitled");
  }

  // Files.

  #blob(id) {
    return this.#rows("SELECT * FROM blobs WHERE id = ?", id)[0];
  }

  #chunk(blob, n) {
    return this.#rows("SELECT * FROM chunks WHERE blob = ? AND n = ?", blob, n)[0];
  }

  #chunks(blob) {
    return this.#rows("SELECT n, sha256 FROM chunks WHERE blob = ? ORDER BY n", blob);
  }

  #completeBlob(id) {
    const blob = this.#blob(id) ?? refuse("blob_not_found");
    return blob.complete ? blob : refuse("blob_incomplete");
  }

  #begin(sender, id, info) {
    if (info.size > LIMITS.max_blob_bytes) refuse("blob_too_large");
    const complete = this.#commit(sender, ({ blobBytes }) => {
      const blob = this.#blob(id);
      if (blob) {
        if (blob.size !== info.size || blob.chunks !== info.chunks) refuse("blob_mismatch");
        return blob.complete === 1;
      }
      if (blobBytes > ALLOWANCE.bytes) refuse("quota_exceeded");
      this.#rows("INSERT INTO blobs (id, size, chunks) VALUES (?, ?, ?)", id, info.size, info.chunks);
      return false;
    });
    return json(200, { complete, have: this.#chunks(id) });
  }

  /**
   * Stores `bytes` as chunk `n` in the step that `check` allows: it throws a refusal, or answers
   * whether the blob is complete already, with this very chunk. Any chunk it replaces is dropped.
   */
  async #storeChunk(sender, blob, n, bytes, hash, { check, finish }) {
    const isHeld = () => {
      const complete = check()?.complete === 1;
      if (complete && this.#chunk(blob, n)?.sha256 !== toHex(hash)) refuse("blob_mismatch");
      return complete;
    };
    const checkRoom = ({ blobBytes }) => {
      const added = bytes.length - (this.#chunk(blob, n)?.size ?? 0);
      if (blobBytes + added > ALLOWANCE.bytes) refuse("quota_exceeded");
      return blobBytes + added;
    };
    if (isHeld()) return;
    checkRoom(this.#living());
    await this.#storeAndCommit(sender, "blobs", bytes, hash, (object, state) => {
      if (isHeld()) return { unused: object };
      const replaced = this.#chunk(blob, n)?.object;
      this.#update({ blobBytes: checkRoom(state) });
      this.#rows(
        "INSERT OR REPLACE INTO chunks VALUES (?, ?, ?, ?, ?)",
        ...[blob, n, toHex(hash), bytes.length, object],
      );
      finish?.();
      return { unused: replaced };
    });
  }

  async #putChunk(sender, { blob, n }, bytes, hash) {
    const check = () => {
      const info = this.#blob(blob) ?? refuse("blob_not_found");
      return chunkLength(info, n) === bytes.length ? info : refuse("malformed_request");
    };
    check();
    await this.#storeChunk(sender, blob, Number(n), bytes, hash, { check });
    return noContent();
  }

  async #whole(sender, blob, bytes, hash) {
    const info = blobInfo({ size: bytes.length, chunks: 1 });
    const check = () => {
      const begun = this.#blob(blob);
      if (begun && (begun.size !== info.size || begun.chunks !== 1)) refuse("blob_mismatch");
      return begun;
    };
    const finish = () =>
      this.#rows("INSERT OR REPLACE INTO blobs VALUES (?, ?, 1, 1)", blob, info.size);
    await this.#storeChunk(sender, blob, 0, bytes, hash, { check, finish });
    return json(200, info);
  }

  async #complete(sender, id, digest) {
    // Hashing awaits, so a chunk may be replaced meanwhile: then hash again what is there now.
    for (;;) {
      const blob = this.#blob(id) ?? refuse("blob_not_found");
      const hashes = this.#chunks(id).map((chunk) => chunk.sha256);
      if (hashes.length < blob.chunks) refuse("blob_incomplete");
      if (toHex(await sha256(concat(hashes.map(fromHex)))) !== digest) refuse("blob_mismatch");
      const isDone = this.#commit(sender, () => {
        const now = this.#chunks(id).map((chunk) => chunk.sha256);
        if (now.join() !== hashes.join()) return false;
        if (!blob.complete) this.#rows("UPDATE blobs SET complete = 1 WHERE id = ?", id);
        return true;
      });
      if (isDone) return json(200, shape(blob));
    }
  }

  async #getChunk({ blob, n }) {
    const info = this.#blob(blob) ?? refuse("blob_not_found");
    if (n >= BigInt(info.chunks)) refuse("malformed_request");
    if (!info.complete) refuse("blob_incomplete");
    return binary(await this.#load(this.#chunk(blob, Number(n))));
  }
}

const isOver = ({ deleted, expires }) => deleted || Date.now() >= expires;

/** Refuses with `internal`: the contract has no code for a body the server cannot read. */
function bodyLost() {
  throw new Error("a stored body is missing or cut short");
}

const shape = ({ size, chunks }) => ({ size, chunks });

function publicKeyField(value) {
  const key = hexField(value, 32);
  return isPublicKey(key) ? key : refuse("malformed_request");
}

/** A wrap key and its proof, both or neither, and the membership proof, kept as it came. */
function memberFields({ wrap_key, wrap_proof, member_proof }) {
  const wrapKey = optionalHex(wrap_key, 32);
  const wrapProof = optionalHex(wrap_proof, 64);
  if ((wrapKey === null) !== (wrapProof === null)) refuse("malformed_request");
  return { wrapKey, wrapProof, proof: optionalHex(member_proof, 32) };
}

async function checkWrapProof(library, publicKey, { wrapKey, wrapProof }) {
  if (wrapKey && !(await verifyWrapProof(library, publicKey, wrapKey, wrapProof))) refuse("invalid_proof");
}
