// What the conformance suite cannot see from outside: the clock, a stop between two writes, races,
// the full log and allowance, a library's end, and what someone without a token can do. Every test
// runs for a server that keeps bodies in R2 and for one that keeps them in its Durable Objects.

import assert from "node:assert/strict";
import { mock, test as nodeTest } from "node:test";
import { localServer } from "../local/platform.js";
import { ALLOWANCE, LIMITS, PATIENCE, SEALED_CHUNK_LEN, concat, toHex } from "../src/wire.js";
import { sha256 } from "../src/auth.js";
import { CREATE_KEY, Device, Member, ORIGIN, limit, proveWrap, refusedWith, soon, token } from "./client.js";

const START = 1_800_000_000;
const blobId = (n) => toHex(new Uint8Array(32).fill(n));

/** Stops the clock at `START` for one test; `set` moves it, in unix seconds. */
function clock(t) {
  mock.timers.enable({ apis: ["Date"], now: START * 1000 });
  t.after(() => mock.timers.reset());
  return { set: (secs) => mock.timers.setTime(secs * 1000) };
}

/** Holds the next `operation` on the bucket: `reached` resolves when it is held. */
function hold(bucket, operation) {
  const [reached, released] = [Promise.withResolvers(), Promise.withResolvers()];
  bucket.before = async (called) => {
    if (called !== operation) return;
    bucket.before = async () => {};
    reached.resolve();
    await released.promise;
  };
  return { reached: reached.promise, release: released.resolve };
}

/** Holds the `n`th signature check from now. For an append the second is that of its envelope. */
function holdCheck(n) {
  const { subtle } = globalThis.crypto;
  const plain = subtle.verify;
  const [reached, released] = [Promise.withResolvers(), Promise.withResolvers()];
  let checks = 0;
  subtle.verify = async (...args) => {
    if (++checks === n) {
      subtle.verify = plain;
      reached.resolve();
      await released.promise;
    }
    return plain.apply(subtle, args);
  };
  return { reached: reached.promise, release: released.resolve };
}

/** Makes the member's database refuse the statement that starts so, until the answer is called. */
function breakStatement(member, start) {
  const { sql } = member.storage;
  const plain = sql.exec;
  sql.exec = (query, ...values) => {
    if (query.startsWith(start)) throw new Error("the database is out of reach");
    return plain(query, ...values);
  };
  return () => (sql.exec = plain);
}

/** `request` with a body that arrives only when `finish` is called. */
function slowly(request, bytes) {
  let finish;
  const body = new ReadableStream({
    start(controller) {
      finish = () => {
        controller.enqueue(bytes);
        controller.close();
      };
    },
  });
  const { url, headers } = request;
  return { request: new Request(url, { method: "POST", headers, body, duplex: "half" }), finish };
}

const seqOf = async (answer) => (await answer.json()).seq;

/** Every test, for a server that keeps bodies in `store`. */
export function testServer(store) {
  const isR2 = store === "r2";
  const test = (name, run) => nodeTest(`${store}: ${name}`, run);
  const serverWith = (vars) => localServer(store, { STAGING_CREATE_KEY: CREATE_KEY, ...vars });

  /** How many bodies the server holds, in all its libraries. */
  function stored({ env }) {
    if (isR2) return env.BODIES.objects.size;
    const count = (storage) => {
      const hasTable = storage.sql.exec("SELECT 1 FROM sqlite_schema WHERE name = 'bodies'").toArray();
      if (hasTable.length === 0) return 0;
      return storage.sql.exec("SELECT count(DISTINCT key) AS n FROM bodies").toArray()[0].n;
    };
    return [...env.LIBRARIES.storages.values()].reduce((sum, storage) => sum + count(storage), 0);
  }

  /** Counts the bodies of envelopes and chunks read from now on, wherever they are kept. */
  function countReads(member) {
    if (isR2) {
      const { counts } = member.server.env.BODIES;
      const before = counts.get;
      return () => counts.get - before;
    }
    const { sql } = member.storage;
    const plain = sql.exec;
    let reads = 0;
    sql.exec = (query, ...values) => {
      if (/^SELECT.* FROM bodies/.test(query)) reads++;
      return plain(query, ...values);
    };
    return () => reads;
  }

  /**
   * Holds the next append as late as another request can still come between: with R2 while its body
   * is stored, and otherwise while its signature is checked.
   */
  const holdAppend = ({ env }) => (isR2 ? hold(env.BODIES, "put") : holdCheck(2));

  test("nothing is served without the staging environment's own configuration", async () => {
    for (const FONGO_ENVIRONMENT of [undefined, "production", ""]) {
      const server = await serverWith({ FONGO_ENVIRONMENT });
      await refusedWith(await server.fetch(new Request(`${ORIGIN}/v1/capabilities`)), "internal");
      const member = await Member.start(server);
      await refusedWith(await member.sendCreate({ entitlement: await token(member.library) }), "internal");
      assert.equal(server.env.LIBRARIES.storages.size, 0);
    }
  });

  test("nothing is served where it is not said where bodies go", async () => {
    for (const vars of [{ BODY_STORE: undefined }, { BODY_STORE: "kv" }, { BODY_STORE: "r2", BODIES: undefined }]) {
      const server = await serverWith(vars);
      await refusedWith(await server.fetch(new Request(`${ORIGIN}/v1/capabilities`)), "internal");
      const member = await Member.start(server);
      await refusedWith(await member.sendCreate({ entitlement: await token(member.library) }), "internal");
      assert.equal(server.env.LIBRARIES.storages.size, 0);
    }
  });

  test("every answer names the environment and may not be cached", async () => {
    const server = await serverWith();
    const member = await Member.create(server);
    const missing = await server.fetch(new Request(`${ORIGIN}/v1/nothing`));
    const capabilities = await server.fetch(new Request(`${ORIGIN}/v1/capabilities`));
    assert.equal(capabilities.headers.get("x-fongo-body-store"), store);
    assert.equal((await capabilities.clone().json()).read_have, true);
    assert.match(capabilities.headers.get("date"), /^\w{3}, \d\d \w{3} \d{4} \d\d:\d\d:\d\d GMT$/);
    for (const answer of [missing, capabilities, await member.get("devices"), await member.get("status")]) {
      assert.equal(answer.headers.get("x-fongo-environment"), "staging-test");
      assert.match(answer.headers.get("cache-control"), /no-store/);
    }
  });

  test("without a token for that library nobody creates one or makes the server store anything", async () => {
    const server = await serverWith();
    const member = await Member.start(server);
    const now = Math.floor(Date.now() / 1000);
    for (const entitlement of [
      undefined,
      null,
      "",
      "conformance",
      await token("00".repeat(16)),
      await token(member.library, now - 1),
      await token(member.library, now + 2 * 24 * 3600),
      await token(member.library, now + 60, "08".repeat(32)),
    ]) {
      await refusedWith(await member.sendCreate({ entitlement }), "not_entitled");
    }
    await refusedWith(await member.get("devices"), "library_not_found");
    await refusedWith(await member.append(), "library_not_found");
    assert.ok(member.storage.isEmpty);
    if (isR2) assert.deepEqual(server.env.BODIES.counts, { put: 0, get: 0, head: 0, list: 0, delete: 0 });

    // A deployment without a key, or with one too short, creates nothing for anyone.
    for (const STAGING_CREATE_KEY of [undefined, "", "0707"]) {
      const closed = await Member.start(await serverWith({ STAGING_CREATE_KEY }));
      const entitlement = await token(closed.library);
      await refusedWith(await closed.sendCreate({ entitlement }), "not_entitled");
    }
  });

  test("a refused create's nonce is used up, and a later create with a token works", async () => {
    const server = await serverWith();
    const member = await Member.start(server);
    const request = await member.device.request("POST", "/v1/libraries", {
      library: member.library,
      device_key: member.device.publicKey,
      recovery_key: member.recovery.publicKey,
      proof: "00".repeat(64),
    });
    await refusedWith(await server.fetch(request.clone()), "invalid_proof");
    await refusedWith(await server.fetch(request.clone()), "replayed_request");
    assert.equal((await member.sendCreate({ entitlement: await token(member.library) })).status, 201);
  });

  test("a stranger's create of a library that exists stores nothing", async () => {
    const server = await serverWith();
    const member = await Member.create(server);
    const rows = () => member.rows("SELECT count(*) AS n FROM nonces")[0].n;
    const before = rows();
    const stranger = new Member(server, member.library, await Device.generate(), member.recovery);
    for (let i = 0; i < 3; i++) await refusedWith(await stranger.sendCreate(), "library_exists");
    assert.equal(rows(), before);
    // One by the library's own device is remembered, on every route.
    const nonce = "ab".repeat(16);
    const signed = await member.device.request("POST", "/v1/libraries", {
      library: member.library,
      device_key: member.device.publicKey,
      recovery_key: member.recovery.publicKey,
      proof: "00".repeat(64),
    }, { nonce });
    await refusedWith(await server.fetch(signed), "invalid_proof");
    server.env.LIBRARIES.evict(member.library);
    await refusedWith(await member.get("devices", { nonce }), "replayed_request");
  });

  test("keys that devices could not read back are not stored", async () => {
    const member = await Member.create(await serverWith());
    for (const device_key of ["00".repeat(32), `01${"00".repeat(31)}`, "ff".repeat(32)]) {
      await refusedWith(await member.post("devices", { device_key }), "malformed_request");
    }
    const { devices } = await (await member.get("devices")).json();
    assert.equal(devices.length, 2);
  });

  test("a wrap key comes with its proof, at an add and at a create", async () => {
    const server = await serverWith();
    const member = await Member.create(server);
    const device = await Device.generate();
    const add = (fields) => member.post("devices", { device_key: device.publicKey, ...fields });
    const good = await proveWrap(member.library, device);
    await refusedWith(await add(await proveWrap(member.library, device, member.device)), "invalid_proof");
    await refusedWith(await add({ wrap_key: good.wrap_key }), "malformed_request");
    assert.equal((await add(good)).status, 201);
    const other = await Member.start(server);
    const create = async (signer) =>
      other.sendCreate({
        entitlement: await token(other.library),
        ...(await proveWrap(other.library, other.device, signer)),
      });
    await refusedWith(await create(device), "invalid_proof");
    assert.equal((await create(other.device)).status, 201);
  });

  test("a create is checked as any request is, and once made is not repeated", async () => {
    const server = await serverWith();
    const member = await Member.start(server);
    const entitlement = await token(member.library);
    let sent;
    /** Sends a create as it is after one header of it was replaced. */
    const create = (name, value, recovery = member.recovery) => {
      const fetch = (request) => {
        if (name) request.headers.set(name, value);
        sent = request.clone();
        return server.fetch(request);
      };
      return new Member({ fetch }, member.library, member.device, recovery).sendCreate({ entitlement });
    };
    await refusedWith(await create("x-fongo-signature", "00".repeat(64)), "bad_signature");
    await refusedWith(await create("x-fongo-timestamp", "1700000000"), "stale_request");
    // Signed by its device_key, but in another device's name.
    const { id } = member.device;
    member.device.id = member.recovery.id;
    await refusedWith(await create(), "bad_signature");
    member.device.id = id;
    await refusedWith(await create(undefined, undefined, member.device), "malformed_request");
    assert.equal((await create()).status, 201);
    server.env.LIBRARIES.evict(member.library);
    await refusedWith(await server.fetch(sent), "replayed_request");
  });

  test("one library's device and token are of no use in another", async () => {
    const server = await serverWith();
    const [one, other] = [await Member.create(server), await Member.create(server)];
    const stranger = new Member(server, other.library, one.device, one.recovery);
    await refusedWith(await stranger.get("devices"), "unknown_device");
    await refusedWith(await stranger.append(), "unknown_device");
    const entitlement = await token(one.library);
    await refusedWith(await other.post("entitlement", { entitlement }), "not_entitled");
    assert.equal((await one.post("entitlement", { entitlement })).status, 200);
  });

  test("a nonce is kept until its request is too old, up to twice the skew", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith());
    const skew = LIMITS.skew_secs;
    const request = await member.request("GET", "devices", undefined, { at: START + skew });
    const again = () => member.server.fetch(request.clone());
    assert.equal((await again()).status, 200);
    for (const later of [skew + 1, 2 * skew]) {
      time.set(START + later);
      member.server.env.LIBRARIES.evict(member.library);
      // The fresh request clears out old nonces first, and must not take this one with them.
      assert.equal((await member.get("devices")).status, 200);
      await refusedWith(await again(), "replayed_request");
    }
    time.set(START + 2 * skew + 1);
    await refusedWith(await again(), "stale_request");
    time.set(START + 4 * skew + 3600);
    member.server.env.LIBRARIES.evict(member.library);
    await member.get("devices");
    assert.equal(member.rows("SELECT count(*) AS n FROM nonces")[0].n, 1);
  });

  test("a clock set back lets nothing be sent again", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith());
    const second = await Device.generate();
    const skew = LIMITS.skew_secs;
    const add = await member.request("POST", "devices", { device_key: second.publicKey }, { at: START + skew });
    assert.equal((await member.server.fetch(add.clone())).status, 201);
    assert.equal((await member.post("devices/remove", { device: second.id })).status, 200);
    time.set(START + 2 * skew + 3600);
    member.server.env.LIBRARIES.evict(member.library);
    // The first request of the new instance clears out old nonces.
    assert.equal((await member.get("devices")).status, 200);
    time.set(START + 2 * skew);
    await refusedWith(await member.server.fetch(add.clone()), "replayed_request");
    const { devices } = await (await member.get("devices")).json();
    assert.equal(devices.at(-1).removed, true);
  });

  test("the clock is judged before the signature, on both sides", async (t) => {
    clock(t);
    const member = await Member.create(await serverWith());
    const skew = LIMITS.skew_secs;
    const send = async (at, isForged) => {
      const request = await member.request("GET", "devices", undefined, { at });
      if (isForged) request.headers.set("x-fongo-signature", "00".repeat(64));
      return member.server.fetch(request);
    };
    for (const at of [START - skew, START + skew]) assert.equal((await send(at)).status, 200);
    for (const at of [START - skew - 1, START + skew + 1]) {
      for (const isForged of [false, true]) await refusedWith(await send(at, isForged), "stale_request");
    }
    await refusedWith(await send(START, true), "bad_signature");
  });

  test("a request sent again cannot outlive its nonce by sending its body slowly", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith());
    const second = await Device.generate();
    const add = await member.request("POST", "devices", { device_key: second.publicKey });
    const bytes = new Uint8Array(await add.clone().arrayBuffer());
    assert.equal((await member.server.fetch(add.clone())).status, 201);
    assert.equal((await member.post("devices/remove", { device: second.id })).status, 200);

    time.set(START + LIMITS.skew_secs);
    member.server.env.LIBRARIES.evict(member.library);
    const slow = slowly(add, bytes);
    const answer = member.server.fetch(slow.request);
    await soon();
    time.set(START + LIMITS.skew_secs + 1);
    slow.finish();
    await refusedWith(await answer, "stale_request");
    const { devices } = await (await member.get("devices")).json();
    assert.equal(devices.at(-1).removed, true);
  });

  /**
   * A request whose signature is false and whose body stops short of its end after `length` bytes:
   * `answer`, `isAnswered`, and `end`, which ends the body.
   */
  function forged(member, route, length) {
    const parts = Array(Math.ceil(length / (1 << 20))).fill(Math.min(length, 1 << 20));
    const ended = Promise.withResolvers();
    const body = new ReadableStream({
      async pull(controller) {
        if (parts.length > 0) return controller.enqueue(new Uint8Array(parts.pop()));
        await ended.promise;
        controller.close();
      },
    });
    const headers = {
      "x-fongo-device": member.device.id,
      "x-fongo-timestamp": String(Math.floor(Date.now() / 1000)),
      "x-fongo-nonce": "00".repeat(16),
      "x-fongo-signature": "00".repeat(64),
    };
    const url = route === undefined ? `${ORIGIN}/v1/libraries` : `${ORIGIN}/v1/libraries/${member.library}/${route}`;
    const sent = { isAnswered: false, end: ended.resolve };
    const request = new Request(url, { method: "POST", headers, body, duplex: "half" });
    sent.answer = member.server.fetch(request).finally(() => (sent.isAnswered = true));
    return sent;
  }

  const CHUNK = `blobs/${blobId(1)}/chunks/0`;
  /** So many of them, sent one after another. */
  const manyForged = (n, ...request) => Array.from({ length: n }, () => forged(...request));

  /** Resolves when `n` of `sent` are answered; a test that waits for more than ever are runs out. */
  async function answered(sent, n) {
    while (sent.filter(({ isAnswered }) => isAnswered).length < n) await soon();
  }

  /** Ends the bodies of all of `sent` and answers how each was refused. */
  async function endAll(sent) {
    for (const { end } of sent) end();
    return Promise.all(sent.map(async ({ answer }) => (await (await answer).json()).code));
  }

  test("bodies nobody has yet been shown to have signed take little memory", async (t) => {
    const member = await Member.create(await serverWith());
    const sent = manyForged(20, member, CHUNK, 4 << 20);
    await answered(sent, 12);
    await soon();
    // The oldest made way, long before their time was up, and the rest wait on.
    assert.deepEqual(sent.map(({ isAnswered }) => isAnswered), sent.map((_, i) => i < 12));
    const codes = await endAll(sent);
    assert.deepEqual(codes, codes.map((_, i) => (i < 12 ? "rate_limited" : "bad_signature")));
    // What they held is given back: as many fit again as before.
    const again = manyForged(8, member, CHUNK, 4 << 20);
    await soon();
    assert.ok(again.every(({ isAnswered }) => !isAnswered));
    assert.ok((await endAll(again)).every((code) => code === "bad_signature"));
  });

  test("bodies held open by a stranger keep nobody else out, nor a device from being removed", async (t) => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    const sent = [
      ...manyForged(12, member, CHUNK, 4 << 20),
      ...manyForged(24, member, "batches", 1 << 20),
      ...manyForged(1100, member, "settled", 600),
    ];
    await soon();
    const full = new Uint8Array(SEALED_CHUNK_LEN);
    assert.equal((await member.post(`blobs/${blobId(1)}/whole`, full)).status, 200);
    const long = await member.device.envelope(member.library, new Uint8Array((1 << 20) - 128));
    for (const envelope of [long, undefined]) assert.equal((await member.append(envelope)).status, 200);
    assert.equal((await member.post("devices/remove", { device: second.device.id })).status, 200);
    await endAll(sent);
  });

  test("each kind of body has a share of its own", async (t) => {
    const member = await Member.create(await serverWith());
    const chunks = manyForged(8, member, CHUNK, 4 << 20);
    const envelopes = manyForged(16, member, "batches", 1 << 20);
    await answered(envelopes, 4);
    await soon();
    assert.equal(chunks.filter(({ isAnswered }) => isAnswered).length, 0);
    assert.equal(envelopes.filter(({ isAnswered }) => isAnswered).length, 4);
    await endAll([...chunks, ...envelopes]);
  });

  test("all libraries together, and creates, have a bound too", async (t) => {
    const server = await serverWith();
    const members = [await Member.create(server), await Member.create(server)];
    const chunks = members.flatMap((member) => manyForged(8, member, CHUNK, 4 << 20));
    // Neither library has more than its share, and there is room for ten.
    await answered(chunks, 6);
    await soon();
    assert.deepEqual(chunks.map(({ isAnswered }) => isAnswered), chunks.map((_, i) => i < 6));
    await endAll(chunks);

    // A create's body is read before anything else is known of it.
    limit(t, PATIENCE.create, "isolate", 8 << 10);
    const creates = manyForged(12, members[0], undefined, 1000);
    await answered(creates, 4);
    await soon();
    assert.deepEqual(creates.map(({ isAnswered }) => isAnswered), creates.map((_, i) => i < 4));
    const other = await Member.start(server);
    assert.equal((await other.sendCreate({ entitlement: await token(other.library) })).status, 201);
    await endAll(creates);
    // The object that a create is handed to counts it again, since it may run elsewhere.
    PATIENCE.create.isolate = 1024;
    const third = await Member.start(server);
    await refusedWith(await third.sendCreate({ entitlement: await token(third.library) }), "rate_limited");
  });

  test("a share may be filled, and not passed by a byte", async (t) => {
    const member = await Member.create(await serverWith());
    for (const scope of ["library", "isolate"]) {
      limit(t, PATIENCE.tiny, scope, 1024);
      assert.equal((await member.post("settled", { seq: 0 })).status, 204);
      PATIENCE.tiny[scope] = 1023;
      await refusedWith(await member.post("settled", { seq: 0 }), "rate_limited");
      PATIENCE.tiny[scope] = 1 << 20;
    }
  });

  test("a body counts until its signature is checked", async (t) => {
    const member = await Member.create(await serverWith());
    limit(t, PATIENCE.tiny, "library", 1024);
    const [one, two] = [
      await member.request("POST", "settled", { seq: 0 }),
      await member.request("POST", "settled", { seq: 0 }),
    ];
    const held = holdCheck(1);
    const first = member.server.fetch(one);
    await held.reached;
    // It has arrived, and so does not give way either.
    await refusedWith(await member.server.fetch(two), "rate_limited");
    held.release();
    assert.equal((await first).status, 204);
  });

  test("each kind of body has its own time to arrive", async (t) => {
    const server = await serverWith();
    const member = await Member.create(server);
    for (const kind of ["tiny", "small", "create"]) limit(t, PATIENCE[kind], "ms", 50);
    const whole = new Uint8Array(50);
    const slow = slowly(await member.request("POST", `blobs/${blobId(1)}/whole`, whole), whole);
    const answer = server.fetch(slow.request);
    // These never end, and are given up on while the chunk is still waited for.
    for (const route of ["settled", "entitlement", undefined]) {
      await refusedWith(await forged(member, route, 10).answer, "rate_limited");
    }
    slow.finish();
    assert.equal((await answer).status, 200);
    for (const [kind, route] of [["envelope", "batches"], ["chunk", CHUNK]]) {
      limit(t, PATIENCE[kind], "ms", 50);
      await refusedWith(await forged(member, route, 10).answer, "rate_limited");
    }
  });

  test("a request refused before its body was read is answered once that has come", async () => {
    const server = await serverWith();
    const member = await Member.create(server);
    const nowhere = new Member(server, "00".repeat(16), member.device, member.recovery);
    const under = (route) => `${ORIGIN}/v1/libraries/${member.library}/${route}`;
    const stated = { "content-length": String(3 << 20) };
    for (const [code, url, headers] of [
      ["not_found", `${ORIGIN}/v1/nothing`],
      ["method_not_allowed", `${ORIGIN}/v1/capabilities`],
      ["too_large", `${ORIGIN}/v1/libraries`, stated],
      ["unauthenticated", under(CHUNK)],
      ["method_not_allowed", under("status")],
      ["too_large", under("batches"), { ...Object.fromEntries((await member.request("GET", "status")).headers), ...stated }],
      ["library_not_found", `${ORIGIN}/v1/libraries/${nowhere.library}/batches`, (await nowhere.request("GET", "status")).headers],
    ]) {
      let left = 3;
      const body = new ReadableStream({
        pull: (controller) => (left-- > 0 ? controller.enqueue(new Uint8Array(1 << 20)) : controller.close()),
      }, { highWaterMark: 0 });
      await refusedWith(await server.fetch(new Request(url, { method: "POST", headers, body, duplex: "half" })), code);
      assert.equal(left, -1, `${code} ${url}`);
    }
  });

  test("a message of a few fields is short", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    const padded = (value, length) => new TextEncoder().encode(JSON.stringify(value).padEnd(length));
    const { id } = second.device;
    await refusedWith(await member.post("devices/remove", padded({ device: id }, 1025)), "too_large");
    assert.equal((await member.post("devices/remove", padded({ device: id }, 1024))).status, 200);
    // The longest the client sends.
    const device = await Device.generate();
    const add = { device_key: device.publicKey, member_proof: "cd".repeat(32), ...(await proveWrap(member.library, device)) };
    assert.ok(JSON.stringify(add).length < 400);
    assert.equal((await member.post("devices", add)).status, 201);
  });

  test("a nonce written in capitals is the same nonce", async () => {
    const member = await Member.create(await serverWith());
    const request = await member.request("GET", "devices", undefined, { nonce: "ab".repeat(16) });
    assert.equal((await member.server.fetch(request.clone())).status, 200);
    const shouted = new Request(request);
    for (const name of ["x-fongo-nonce", "x-fongo-device", "x-fongo-signature"]) {
      shouted.headers.set(name, shouted.headers.get(name).toUpperCase());
    }
    await refusedWith(await member.server.fetch(shouted), "replayed_request");
  });

  test("the recovery key reads and adds devices, does nothing else, and stays", async () => {
    const member = await Member.create(await serverWith());
    const recovery = member.as(member.recovery);
    assert.equal((await recovery.get("devices")).status, 200);
    await recovery.join();
    await refusedWith(await recovery.get("status"), "forbidden");
    await refusedWith(await recovery.post("devices/remove", { device: member.device.id }), "forbidden");
    await refusedWith(await member.post("devices/remove", { device: member.recovery.id }), "forbidden");
  });

  test("a removed device reads nothing, and its nonces are used up, its own alone", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    await member.post("devices/remove", { device: second.device.id });
    const nonce = "ab".repeat(16);
    await refusedWith(await second.get("batches?after=0", { nonce }), "device_removed");
    await refusedWith(await second.get("batches?after=0", { nonce }), "replayed_request");
    assert.equal((await member.get("devices", { nonce })).status, 200);
  });

  test("max_devices counts the devices not removed", async (t) => {
    const member = await Member.create(await serverWith());
    limit(t, LIMITS, "max_devices", 2);
    const second = await member.join();
    const third = await Device.generate();
    const add = (device) => member.post("devices", { device_key: device.publicKey });
    await refusedWith(await add(third), "device_limit");
    await member.post("devices/remove", { device: second.device.id });
    assert.equal((await add(third)).status, 201);
    await refusedWith(await add(second.device), "device_limit");
  });

  test("last_seen is the hour of the last request", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith());
    time.set(START + 7300);
    const { devices } = await (await member.get("devices")).json();
    assert.equal(devices[0].last_seen, START + 7300 - ((START + 7300) % 3600));
    assert.equal(devices[1].last_seen, undefined);
  });

  test("everything kept outlives the instance", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    assert.equal(await seqOf(await member.append()), 1);
    assert.equal((await member.post(`blobs/${blobId(1)}/whole`, new Uint8Array(50))).status, 200);
    const [log, devices] = [await member.log(), await (await member.get("devices")).json()];
    member.server.env.LIBRARIES.evict(member.library);
    assert.deepEqual(await second.log(), log);
    assert.equal((await (await second.get("devices")).json()).devices.length, devices.devices.length);
    assert.equal(await seqOf(await second.append()), 2);
    assert.equal((await second.get(`blobs/${blobId(1)}/chunks/0`)).status, 200);
  });

  test("an append that fails at any step takes no number and leaves nothing", async () => {
    const member = await Member.create(await serverWith());
    const envelope = await member.device.envelope(member.library);
    // With R2 the first fails before the transaction, and the rest within it, after a body is stored.
    if (isR2) {
      const { BODIES } = member.server.env;
      BODIES.before = async () => {
        throw new Error("R2 is down");
      };
      await refusedWith(await member.append(envelope), "internal");
      BODIES.before = async () => {};
    }
    for (const statement of ["INSERT INTO log", ...(isR2 ? [] : ["INSERT INTO bodies"])]) {
      const mend = breakStatement(member, statement);
      await refusedWith(await member.append(envelope), "internal");
      mend();
      assert.deepEqual(await member.log(), []);
      assert.equal(stored(member.server), 0);
    }
    assert.equal(await seqOf(await member.append(envelope)), 1);
    assert.equal(stored(member.server), 1);
  });

  test("an append sent again after the server stopped in the middle of it has one number", async () => {
    const member = await Member.create(await serverWith());
    const envelope = await member.device.envelope(member.library);
    const held = holdAppend(member.server);
    const lost = member.append(envelope);
    await held.reached;
    member.server.env.LIBRARIES.evict(member.library);
    assert.equal(await seqOf(await member.append(envelope)), 1);
    held.release();
    assert.equal(await seqOf(await lost), 1);
    assert.deepEqual(await member.log(), [{ seq: 1, envelope: toHex(envelope) }]);
    assert.equal(stored(member.server), 1);
  });

  test("appends at once are numbered without a gap, and copies of one are one", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    if (isR2) {
      // Bodies are stored in an order unlike the one they came in.
      let turn = 0;
      member.server.env.BODIES.before = () => new Promise((resolve) => setTimeout(resolve, (turn++ * 7) % 5));
    }
    const copy = await member.device.envelope(member.library);
    const answers = await Promise.all([
      ...Array.from({ length: 6 }, () => member.append()),
      ...Array.from({ length: 6 }, () => second.append()),
      ...Array.from({ length: 6 }, () => member.append(copy)),
    ]);
    const numbers = await Promise.all(answers.map(seqOf));
    assert.equal(new Set(numbers.slice(12)).size, 1);
    assert.deepEqual([...new Set(numbers)].sort((a, b) => a - b), Array.from({ length: 13 }, (_, i) => i + 1));
    const log = await member.log();
    assert.deepEqual(log.map(({ seq }) => seq), Array.from({ length: 13 }, (_, i) => i + 1));
    assert.equal(log[numbers[12] - 1].envelope, toHex(copy));
    assert.equal(stored(member.server), 13);
  });

  test("a device removed while its append is stored has not appended", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    const held = holdAppend(member.server);
    const append = second.append();
    await held.reached;
    assert.equal((await member.post("devices/remove", { device: second.device.id })).status, 200);
    held.release();
    await refusedWith(await append, "device_removed");
    assert.deepEqual(await member.log(), []);
    assert.equal(stored(member.server), 0);
  });

  /** The body the log names at `seq`: `lose()` deletes it, and `put(bytes)` puts others there. */
  function bodyAt(member, seq) {
    const [{ object: key }] = member.rows("SELECT object FROM log WHERE seq = ?", seq);
    const { BODIES } = member.server.env;
    const lose = () => {
      if (isR2) BODIES.objects.delete(key);
      else member.rows("DELETE FROM bodies WHERE key = ?", key);
    };
    const put = (bytes) => {
      lose();
      if (isR2) BODIES.objects.set(key, bytes);
      else member.rows("INSERT INTO bodies VALUES (?, 0, ?)", key, bytes.slice().buffer);
    };
    return { lose, put };
  }

  test("a page ends before a body that is gone, says that more follow, and none begins with it", async () => {
    const { member, read, page, hashes } = await withLog();
    const [, , third] = await member.log();
    const body = bodyAt(member, 3);
    const envelope = Uint8Array.from(Buffer.from(third.envelope, "hex"));
    for (const damage of [() => body.lose(), () => body.put(envelope.slice(1))]) {
      damage();
      assert.equal(await read("after=0"), page(1, 1, 2));
      assert.equal(await read("after=0&limit=3"), page(1, 1, 2));
      assert.equal(await read("after=0&limit=2"), page(1, 1, 2));
      assert.equal(await read(`after=1&limit=9&have=${hashes[0]}`), page(3, 2, 2));
      assert.equal(await read(`after=2&limit=9&have=${hashes[0]}`), page(1, 2, 2));
      for (const query of ["after=2", `after=2&limit=9&have=${hashes[1]}`, `after=3&limit=9&have=${hashes[1]}`]) {
        await refusedWith(await member.get(`batches?${query}`), "internal");
      }
      // Whoever has read past it goes on.
      assert.equal(await read("after=3"), page(0, 4, 4));
      assert.equal(await read(`after=3&limit=9&have=${hashes[2]}`), page(2, 4, 4));
    }
    body.put(envelope);
    assert.equal(await read("after=0"), page(0, 1, 4));
  });

  test("an append sent again whose body is gone has it stored again, under its number", async (t) => {
    const { member, read, page } = await withLog();
    const log = await member.log();
    const second = Uint8Array.from(Buffer.from(log[1].envelope, "hex"));
    const claiming = (n) => concat([Uint8Array.of(1), new Uint8Array(32).fill(n), second]);
    const before = member.storage.kv.get("library");
    // The log has no room, and needs none for an envelope it holds.
    limit(t, LIMITS, "max_library_bytes", before.logBytes);
    // Stored again it is under another key, so each finds the body anew.
    for (const damage of [(body) => body.lose(), (body) => body.put(second.slice(1))]) {
      damage(bodyAt(member, 2));
      await refusedWith(await member.get("batches?after=1"), "internal");
      assert.equal(await seqOf(await member.append(second)), 2);
      assert.equal(await read("after=0"), page(0, 1, 4));
      assert.equal(stored(member.server), 4);
    }
    bodyAt(member, 2).lose();
    assert.equal(await seqOf(await member.post("batches/claiming", claiming(9))), 2);
    assert.equal(await read("after=0"), page(0, 1, 4));
    assert.equal(member.rows("SELECT seq FROM claims WHERE blob = ?", blobId(9))[0].seq, 4);
    assert.deepEqual(member.storage.kv.get("library"), before);
  });

  if (isR2) {
    test("an append sent again while R2 does not say whether its body is there is not answered as stored", async () => {
      const { member } = await withLog();
      const { BODIES } = member.server.env;
      const [first] = await member.log();
      const envelope = Uint8Array.from(Buffer.from(first.envelope, "hex"));
      BODIES.before = async () => {
        throw new Error("R2 is down");
      };
      await refusedWith(await member.append(envelope), "internal");
      BODIES.before = async () => {};
      assert.equal(await seqOf(await member.append(envelope)), 1);
    });
  }

  test("copies at once of an append whose body is gone leave one body", async () => {
    const { member } = await withLog();
    const log = await member.log();
    bodyAt(member, 1).lose();
    const envelope = Uint8Array.from(Buffer.from(log[0].envelope, "hex"));
    const held = holdAppend(member.server);
    const first = member.append(envelope);
    await held.reached;
    assert.equal(await seqOf(await member.append(envelope)), 1);
    held.release();
    assert.equal(await seqOf(await first), 1);
    assert.deepEqual(await member.log(), log);
    assert.equal(stored(member.server), 4);
  });

  test("an append sent again whose body is there stores nothing", async () => {
    const { member } = await withLog();
    const objects = () => member.rows("SELECT object FROM log ORDER BY seq");
    const [log, before] = [await member.log(), objects()];
    const puts = member.server.env.BODIES?.counts.put;
    for (const { seq, envelope } of log) {
      assert.equal(await seqOf(await member.append(Uint8Array.from(Buffer.from(envelope, "hex")))), seq);
    }
    assert.deepEqual(objects(), before);
    assert.equal(member.server.env.BODIES?.counts.put, puts);
    assert.equal(stored(member.server), 4);
  });

  test("an envelope is the sender's own, unchanged, and for this library", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    await refusedWith(await member.append(await second.device.envelope(member.library)), "envelope_wrong_device");
    const changed = await member.device.envelope(member.library);
    changed[70] ^= 1;
    await refusedWith(await member.append(changed), "envelope_bad_signature");
    const foreign = await member.device.envelope("00".repeat(16));
    await refusedWith(await member.append(foreign), "envelope_wrong_library");
    assert.deepEqual(await member.log(), []);
  });

  test("a claiming append's envelope and ids each have their own limit", async () => {
    const member = await Member.create(await serverWith());
    const claiming = (n, envelope) => {
      const ids = Array.from({ length: n }, (_, i) => new Uint8Array(32).fill(i));
      return member.post("batches/claiming", concat([Uint8Array.of(n), ...ids, envelope]));
    };
    const long = await member.device.envelope(member.library, new Uint8Array((1 << 20) - 127));
    assert.equal(long.length, LIMITS.max_batch_bytes + 1);
    await refusedWith(await claiming(1, long), "too_large");
    const envelope = await member.device.envelope(member.library);
    await refusedWith(await claiming(65, envelope), "malformed_request");
    assert.equal(await seqOf(await claiming(64, envelope)), 1);
    const list = (n) => ({ ids: Array.from({ length: n }, (_, i) => blobId(i)) });
    assert.equal((await member.post("blobs/query", list(64))).status, 200);
    await refusedWith(await member.post("blobs/query", list(65)), "malformed_request");
  });

  test("a page keeps to the limit asked for and to those the capabilities state", async (t) => {
    const member = await Member.create(await serverWith());
    const envelope = () => member.device.envelope(member.library, new Uint8Array(40));
    const size = (await envelope()).length;
    for (let i = 0; i < 4; i++) await member.append(await envelope());
    /** How many envelopes a page has, and whether more follow. */
    const page = async (query) => {
      const bytes = new Uint8Array(await (await member.get(`batches?${query}`)).arrayBuffer());
      return [bytes[2], bytes[1]];
    };
    assert.deepEqual(await page("after=0&limit=3"), [3, 1]);
    assert.deepEqual(await page("after=1&limit=3"), [3, 0]);
    limit(t, LIMITS, "max_page_batches", 2);
    assert.deepEqual(await page("after=0&limit=1000"), [2, 1]);
    LIMITS.max_page_batches = 32;
    limit(t, LIMITS, "max_page_bytes", 2 * size);
    assert.deepEqual(await page("after=0"), [2, 1]);
    LIMITS.max_page_bytes = size - 1;
    assert.deepEqual(await page("after=0"), [1, 1]);
  });

  /** A member whose log holds four envelopes, one of them from a claiming append, and those. */
  async function withLog() {
    const member = await Member.create(await serverWith());
    const envelopes = [];
    for (let i = 0; i < 4; i++) envelopes.push(await member.device.envelope(member.library));
    for (const [i, envelope] of envelopes.entries()) {
      const claiming = concat([Uint8Array.of(1), new Uint8Array(32).fill(7), envelope]);
      const answer = i === 2 ? member.post("batches/claiming", claiming) : member.append(envelope);
      assert.equal(await seqOf(await answer), i + 1);
    }
    const read = async (query) => {
      const answer = await member.get(`batches?${query}`);
      assert.equal(answer.status, 200, query);
      return toHex(new Uint8Array(await answer.arrayBuffer()));
    };
    /** The page with `flags` that holds the envelopes from number `first` to `last`, in hex. */
    const page = (flags, first, last) => {
      const batches = envelopes.slice(first - 1, last).map((envelope, i) => {
        // Two bytes of length: these envelopes are of 166 bytes.
        const length = Uint8Array.of((envelope.length & 0x7f) | 0x80, envelope.length >> 7);
        return toHex(concat([Uint8Array.of(0, 0, 0, 0, 0, 0, 0, first + i), length, envelope]));
      });
      return toHex(Uint8Array.of(1, flags, batches.length)) + batches.join("");
    };
    const hashes = await Promise.all(envelopes.map(async (envelope) => toHex(await sha256(envelope))));
    return { member, read, page, hashes };
  }

  test("a read that names no envelope is answered as ever", async () => {
    const { read, page } = await withLog();
    assert.equal(await read("after=0"), page(0, 1, 4));
    assert.equal(await read("after=0&limit=2"), page(1, 1, 2));
    assert.equal(await read("after=3&limit=1"), page(0, 4, 4));
    for (const after of [4, 5, 2n ** 64n - 1n]) assert.equal(await read(`after=${after}`), "010000");
  });

  test("a read that has the envelope at its number gets what follows, and that one is not read", async (t) => {
    const { member, read, page, hashes } = await withLog();
    // What is compared is stored, not remembered.
    member.server.env.LIBRARIES.evict(member.library);
    const reads = countReads(member);
    assert.equal(await read(`after=4&limit=256&have=${hashes[3]}`), "010200");
    assert.equal(reads(), 0);
    assert.equal(await read(`after=3&limit=256&have=${hashes[2]}`), page(2, 4, 4));
    assert.equal(reads(), 1);
    assert.equal(await read(`after=1&limit=2&have=${hashes[0]}`), page(3, 2, 3));
    assert.equal(reads(), 3);
    limit(t, LIMITS, "max_page_batches", 1);
    assert.equal(await read(`after=1&limit=2&have=${hashes[0]}`), page(3, 2, 2));
  });

  test("a read that has another envelope, or one past the log, is answered as from one before", async () => {
    const { read, page, hashes } = await withLog();
    const none = "00".repeat(32);
    for (const [after, have, due] of [
      [1, none, page(1, 1, 2)],
      [2, hashes[0], page(1, 2, 3)],
      [2, hashes[2], page(1, 2, 3)],
      [4, hashes[0], page(0, 4, 4)],
      ...[5, 6, 2n ** 53n + 1n, 2n ** 64n - 1n].map((past) => [past, hashes[3], "010000"]),
    ]) {
      // Twice, so that a hash that was sent is not taken for one that is stored.
      for (let i = 0; i < 2; i++) assert.equal(await read(`after=${after}&limit=2&have=${have}`), due);
      assert.equal(await read(`after=${BigInt(after) - 1n}&limit=2`), due);
    }
  });

  test("a read names an envelope in the documented form or is malformed", async () => {
    const { member, hashes } = await withLog();
    const [have] = hashes;
    for (const query of [
      `after=0&limit=1&have=${have}`,
      `after=1&have=${have}`,
      `after=1&have=${have}&limit=1`,
      `after=1&limit=0&have=${have}`,
      `after=1&limit=1&have=${"0A".repeat(32)}`,
      `after=1&limit=1&have=${have.slice(2)}`,
      `after=1&limit=1&have=${have}&have=${have}`,
      "after=1&limit=1&have=",
    ]) {
      await refusedWith(await member.get(`batches?${query}`), "malformed_request");
    }
  });

  test("a read that has an envelope is refused as the plain one is, before it is compared", async (t) => {
    clock(t);
    const { member, hashes } = await withLog();
    const stranger = member.as(await Device.generate());
    const removed = await member.join();
    assert.equal((await member.post("devices/remove", { device: removed.device.id })).status, 200);
    const signed = (by, options) => (query) => by.request("GET", `batches?${query}`, undefined, options);
    const old = { at: START - 3600 };
    const unsigned = async (query) => new Request((await signed(member)(query)).url);
    const altered = (by, options) => async (query) => {
      const request = await signed(by, options)(query);
      const signature = request.headers.get("x-fongo-signature");
      request.headers.set("x-fongo-signature", (signature[0] === "0" ? "1" : "0") + signature.slice(1));
      return request;
    };
    const senders = [
      ["unauthenticated", unsigned],
      ["unknown_device", signed(stranger)],
      ["unknown_device", altered(stranger)],
      ["bad_signature", altered(member)],
      ["bad_signature", altered(removed)],
      // Signed for the plain read, whatever is asked.
      ["bad_signature", async (query) => new Request(await unsigned(query), await signed(member)("after=1"))],
      ["stale_request", signed(member, old)],
      ["stale_request", altered(member, old)],
      ["replayed_request", async (query) => {
        const request = await signed(member)(query);
        await member.server.fetch(request.clone());
        return request;
      }],
      ["forbidden", signed(member.as(member.recovery))],
      ["device_removed", signed(removed)],
    ];

    const { sql } = member.storage;
    const plain = sql.exec;
    let looks = 0;
    sql.exec = (query, ...values) => {
      if (/ FROM (log|bodies)\b/.test(query)) looks++;
      return plain(query, ...values);
    };
    for (const [code, make] of senders) {
      const answers = [];
      // The plain read, then ones that have the right envelope, another of the log, none, and no hash.
      for (const have of [undefined, hashes[3], hashes[0], "00".repeat(32), "0"]) {
        const request = await make(`after=4&limit=1${have === undefined ? "" : `&have=${have}`}`);
        looks = 0;
        const answer = await member.server.fetch(request);
        assert.equal(looks, 0, `${code}: the log was looked at`);
        answers.push([answer.status, [...answer.headers], await answer.text()]);
      }
      assert.equal(JSON.parse(answers[0][2]).code, code);
      for (const answer of answers) assert.deepEqual(answer, answers[0], code);
    }
    // What was counted is counted where a read is served.
    looks = 0;
    assert.equal((await member.get(`batches?after=4&limit=1&have=${hashes[3]}`)).status, 200);
    assert.ok(looks > 0);
  });

  test("a claiming append's envelope is matched by its own hash, not by that of the request", async () => {
    const { member, read, page, hashes } = await withLog();
    const other = await member.join();
    let seq = 4;
    for (const by of [member, other]) {
      for (const n of [0, 1, 64]) {
        const envelope = await by.device.envelope(member.library);
        const ids = Array.from({ length: n }, (_, i) => new Uint8Array(32).fill(i));
        const body = concat([Uint8Array.of(n), ...ids, envelope]);
        assert.equal(await seqOf(await by.post("batches/claiming", body)), ++seq);
        const query = `after=${seq}&limit=1&have=`;
        assert.equal(await read(query + toHex(await sha256(envelope))), "010200");
        assert.equal(await read(query + toHex(await sha256(body))), await read(`after=${seq - 1}&limit=1`));
      }
    }
    // One that a claiming append sends again keeps its number and its hash.
    const [first] = await member.log();
    const again = concat([Uint8Array.of(1), new Uint8Array(32).fill(9), Buffer.from(first.envelope, "hex")]);
    assert.equal(await seqOf(await member.post("batches/claiming", again)), 1);
    assert.equal(await read(`after=1&limit=1&have=${hashes[0]}`), page(3, 2, 2));
  });

  test("a page after an envelope that matched keeps to the same limits as any other", async (t) => {
    const { member, read, page, hashes } = await withLog();
    const [{ size }] = member.rows("SELECT size FROM log WHERE seq = 1");
    const matched = (after, most) => read(`after=${after}&limit=${most}&have=${hashes[after - 1]}`);
    assert.equal(await matched(1, 1), page(3, 2, 2));
    assert.equal(await matched(1, 2), page(3, 2, 3));
    assert.equal(await matched(1, 3), page(2, 2, 4));
    assert.equal(await matched(1, 2 ** 32 - 1), page(2, 2, 4));
    limit(t, LIMITS, "max_page_batches", 2);
    assert.equal(await matched(1, 1000), page(3, 2, 3));
    assert.equal(await matched(2, 1000), page(2, 3, 4));
    assert.equal(await matched(1, 1), page(3, 2, 2));
    LIMITS.max_page_batches = 32;
    limit(t, LIMITS, "max_page_bytes", 2 * size);
    assert.equal(await matched(1, 1000), page(3, 2, 3));
    assert.equal(await matched(2, 1000), page(2, 3, 4));
    assert.equal(await matched(1, 1), page(3, 2, 2));
    // The envelope that matched is not in the page and does not count, and one always fits.
    for (const bytes of [2 * size - 1, size - 1]) {
      LIMITS.max_page_bytes = bytes;
      assert.equal(await matched(1, 1000), page(3, 2, 2));
      assert.equal(await matched(3, 1000), page(2, 4, 4));
    }
  });

  test("the log and the allowance may each be filled exactly", async (t) => {
    const member = await Member.create(await serverWith());
    const envelope = await member.device.envelope(member.library);
    limit(t, LIMITS, "max_library_bytes", envelope.length);
    assert.equal((await member.append(envelope)).status, 200);
    limit(t, ALLOWANCE, "bytes", 50);
    assert.equal((await member.post(`blobs/${blobId(1)}/whole`, new Uint8Array(50))).status, 200);
    ALLOWANCE.bytes = 49;
    await refusedWith(await member.post(`blobs/${blobId(2)}`, { size: 50, chunks: 1 }), "quota_exceeded");
  });

  test("a full log refuses new envelopes and still knows its own", async (t) => {
    const member = await Member.create(await serverWith());
    const envelope = await member.device.envelope(member.library);
    limit(t, LIMITS, "max_library_bytes", envelope.length + 10);
    assert.equal(await seqOf(await member.append(envelope)), 1);
    await refusedWith(await member.append(), "library_full");
    assert.equal(await seqOf(await member.append(envelope)), 1);
    assert.equal(stored(member.server), 1);
  });

  test("two appends at once do not both take the last of the room", async (t) => {
    const member = await Member.create(await serverWith());
    const envelopes = [await member.device.envelope(member.library), await member.device.envelope(member.library)];
    limit(t, LIMITS, "max_library_bytes", envelopes[0].length + 10);
    const held = holdAppend(member.server);
    const late = member.append(envelopes[0]);
    await held.reached;
    assert.equal(await seqOf(await member.append(envelopes[1])), 1);
    held.release();
    await refusedWith(await late, "library_full");
    assert.equal(stored(member.server), 1);
  });

  test("files past the allowance are refused, and what is stored still works", async (t) => {
    const member = await Member.create(await serverWith());
    limit(t, ALLOWANCE, "bytes", 100);
    const [bytes, more] = [new Uint8Array(80), new Uint8Array(56)];
    assert.equal((await member.post(`blobs/${blobId(1)}/whole`, bytes)).status, 200);
    await refusedWith(await member.post(`blobs/${blobId(2)}/whole`, more), "quota_exceeded");
    // The same bytes again add nothing, and an upload may begin below the allowance.
    assert.equal((await member.post(`blobs/${blobId(1)}/whole`, bytes)).status, 200);
    assert.equal((await member.post(`blobs/${blobId(3)}`, { size: 56, chunks: 1 })).status, 200);
    await refusedWith(await member.post(`blobs/${blobId(3)}/chunks/0`, more), "quota_exceeded");
    const status = await (await member.get("status")).json();
    assert.deepEqual(status, { entitled: true, used_bytes: 80, allowance_bytes: 100 });
    assert.equal(stored(member.server), 1);
  });

  test("a chunk replaced leaves no object behind and counts once", async () => {
    const member = await Member.create(await serverWith());
    const path = `blobs/${blobId(1)}`;
    await member.post(path, { size: 50, chunks: 1 });
    for (const fill of [1, 2, 3]) {
      assert.equal((await member.post(`${path}/chunks/0`, new Uint8Array(50).fill(fill))).status, 204);
    }
    assert.equal(stored(member.server), 1);
    assert.equal((await (await member.get("status")).json()).used_bytes, 50);
  });

  test("a file request that does not fit its blob is refused for what is wrong", async () => {
    const member = await Member.create(await serverWith());
    const path = `blobs/${blobId(1)}`;
    const size = 4_325_376 + 80;
    const last = size - SEALED_CHUNK_LEN;
    await refusedWith(await member.post(path, { size: (33 << 20) + 9 * 40, chunks: 9 }), "blob_too_large");
    assert.equal((await member.post(path, { size, chunks: 2 })).status, 200);
    await refusedWith(await member.post(path, { size: 50, chunks: 1 }), "blob_mismatch");
    await refusedWith(await member.post(`${path}/whole`, new Uint8Array(50)), "blob_mismatch");
    await refusedWith(await member.post(`${path}/chunks/1`, new Uint8Array(last - 1)), "malformed_request");
    // The first chunk's hash sorts after the second's, so that no order but the index's will do.
    const chunks = [undefined, new Uint8Array(last).fill(2)];
    const second = toHex(await sha256(chunks[1]));
    for (let fill = 1; !chunks[0]; fill++) {
      const bytes = new Uint8Array(SEALED_CHUNK_LEN).fill(fill);
      if (toHex(await sha256(bytes)) > second) chunks[0] = bytes;
    }
    const digest = toHex(await sha256(concat(await Promise.all(chunks.map(sha256)))));
    assert.equal((await member.post(`${path}/chunks/1`, chunks[1])).status, 204);
    await refusedWith(await member.post(`${path}/complete`, { digest }), "blob_incomplete");
    await refusedWith(await member.get(path), "blob_incomplete");
    await refusedWith(await member.get(`${path}/chunks/2`), "malformed_request");
    assert.equal((await member.post(`${path}/chunks/0`, chunks[0])).status, 204);
    assert.equal((await member.post(`${path}/complete`, { digest })).status, 200);
    const other = new Uint8Array(SEALED_CHUNK_LEN);
    await refusedWith(await member.post(`${path}/chunks/0`, other), "blob_mismatch");
  });

  test("completing judges the chunks held when it completes, not those it began with", async (t) => {
    const [good, bad] = [new Uint8Array(50).fill(1), new Uint8Array(50).fill(2)];
    const digest = toHex(await sha256(await sha256(good)));
    const { subtle } = globalThis.crypto;
    const plain = subtle.digest;
    t.after(() => (subtle.digest = plain));
    for (const [replacement, outcome] of [[bad, "blob_mismatch"], [good, undefined]]) {
      const member = await Member.create(await serverWith());
      const path = `blobs/${blobId(1)}`;
      await member.post(path, { size: 50, chunks: 1 });
      await member.post(`${path}/chunks/0`, good);
      // Hold the hash over the chunks' hashes, which for one chunk is that of 32 bytes.
      const [reached, released] = [Promise.withResolvers(), Promise.withResolvers()];
      subtle.digest = async (algorithm, bytes) => {
        if (bytes.length === 32 && toHex(bytes) === toHex(await plain.call(subtle, algorithm, good).then((b) => new Uint8Array(b)))) {
          subtle.digest = plain;
          reached.resolve();
          await released.promise;
        }
        return plain.call(subtle, algorithm, bytes);
      };
      const complete = member.post(`${path}/complete`, { digest });
      await reached.promise;
      assert.equal((await member.post(`${path}/chunks/0`, replacement)).status, 204);
      released.resolve();
      const [answer, read] = [await complete, await member.get(`${path}/chunks/0`)];
      if (outcome) {
        await refusedWith(answer, outcome);
        await refusedWith(read, "blob_incomplete");
      } else {
        assert.equal(answer.status, 200);
        assert.deepEqual(new Uint8Array(await read.arrayBuffer()), good);
      }
    }
  });

  test("claims, retirements and settled positions are kept as the contract has them", async () => {
    const member = await Member.create(await serverWith());
    const second = await member.join();
    const [held, unheld] = [blobId(1), blobId(2)];
    await member.post(`blobs/${held}/whole`, new Uint8Array(50));
    const envelope = await member.device.envelope(member.library);
    const claiming = concat([Uint8Array.of(2), new Uint8Array(32).fill(1), new Uint8Array(32).fill(2), envelope]);
    assert.equal(await seqOf(await member.post("batches/claiming", claiming)), 1);
    for (let i = 0; i < 6; i++) await member.append();
    const claims = () => member.rows("SELECT blob, seq FROM claims ORDER BY blob").map((row) => ({ ...row }));
    assert.deepEqual(claims(), [{ blob: held, seq: 1 }, { blob: unheld, seq: 1 }]);
    // A copy the log holds is answered its number, and claims at the head.
    assert.equal(await seqOf(await member.post("batches/claiming", claiming)), 1);
    assert.deepEqual(claims(), [{ blob: held, seq: 7 }, { blob: unheld, seq: 7 }]);

    const retire = (through) => member.post("blobs/retire", { through, ids: [held, unheld] });
    const kept = () => member.rows("SELECT blob, through FROM retirements ORDER BY through");
    await refusedWith(await retire(8), "malformed_request");
    assert.equal((await retire(7)).status, 204);
    assert.deepEqual(kept(), []);
    for (let through = 8; through <= 13; through++) {
      await member.append();
      assert.equal((await retire(through)).status, 204);
      assert.equal((await retire(through)).status, 204);
    }
    assert.deepEqual(kept().map((row) => row.through), [8, 9, 10, 11]);
    assert.ok(kept().every((row) => row.blob === held));

    for (const seq of [5, 3]) assert.equal((await second.post("settled", { seq })).status, 204);
    await member.post("devices/remove", { device: second.device.id });
    assert.equal((await member.post("devices", { device_key: second.device.publicKey })).status, 201);
    const settled = member.rows("SELECT settled FROM devices WHERE id = ?", second.device.id);
    assert.equal(settled[0].settled, 5);
  });

  test("a retirement keeps its first arrival, a void one goes, and nothing settles past the head", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith());
    const id = blobId(1);
    await member.post(`blobs/${id}/whole`, new Uint8Array(50));
    await member.append();
    await refusedWith(await member.post("settled", { seq: 2 }), "malformed_request");
    const retire = async (through) =>
      assert.equal((await member.post("blobs/retire", { through, ids: [id] })).status, 204);
    const kept = () => member.rows("SELECT through, arrived FROM retirements").map((row) => ({ ...row }));
    await retire(1);
    time.set(START + 100);
    await retire(1);
    assert.deepEqual(kept(), [{ through: 1, arrived: START }]);
    await member.post("blobs/claim", { ids: [id] });
    await member.append();
    await retire(2);
    assert.deepEqual(kept(), [{ through: 2, arrived: START + 100 }]);
  });

  // A device may forget a claim only once a query says that the file is not held complete, and that
  // answer is the same for one whose upload is under way.
  test("a file under way is not held yet, and a claim made meanwhile holds once it is", async () => {
    const member = await Member.create(await serverWith());
    const [id, path] = [blobId(1), `blobs/${blobId(1)}`];
    const bytes = new Uint8Array(50);
    const asked = async (what) => (await member.post(`blobs/${what}`, { ids: [id] })).json();
    await member.append();
    await member.post(path, { size: 50, chunks: 1 });
    await member.post(`${path}/chunks/0`, bytes);
    assert.deepEqual(await asked("query"), { complete: [] });
    assert.deepEqual(await asked("claim"), { missing: [id] });
    const digest = toHex(await sha256(await sha256(bytes)));
    assert.equal((await member.post(`${path}/complete`, { digest })).status, 200);
    assert.deepEqual(await asked("query"), { complete: [id] });
    assert.equal((await member.post("blobs/retire", { through: 1, ids: [id] })).status, 204);
    assert.deepEqual(member.rows("SELECT * FROM retirements"), []);
    assert.deepEqual(await asked("claim"), { missing: [] });
  });

  test("a lifetime that is no number of days from 1 to 30 is 7", async (t) => {
    clock(t);
    const lifetimes = { 1: 1, 30: 30, 31: 7, 0: 7, 1.5: 7, "-1": 7, x: 7 };
    for (const [days, lives] of [...Object.entries(lifetimes), [undefined, 7]]) {
      const member = await Member.create(await serverWith({ LIBRARY_TTL_DAYS: days }));
      assert.equal(member.storage.alarmAt, (START + lives * 86_400) * 1000, String(days));
    }
  });

  test("a library that ends while a body arrives is over, whether or not its rows are gone", async (t) => {
    const time = clock(t);
    const query = { ids: [blobId(1)] };
    const bytes = new TextEncoder().encode(JSON.stringify(query));
    for (const isCleared of [false, true]) {
      time.set(START);
      const member = await Member.create(await serverWith({ LIBRARY_TTL_DAYS: "1" }));
      time.set(START + 86_400 - 1);
      const slow = slowly(await member.request("POST", "blobs/query", query), bytes);
      const answer = member.server.fetch(slow.request);
      await soon();
      time.set(START + 86_400);
      if (isCleared) await member.server.env.LIBRARIES.runAlarms();
      slow.finish();
      await refusedWith(await answer, "library_deleted");
    }
  });

  test("a library ends when its time is up, with its files, and its id is never used again", async (t) => {
    const time = clock(t);
    const server = await serverWith({ LIBRARY_TTL_DAYS: "2" });
    const [member, other] = [await Member.create(server), await Member.start(server)];
    const { LIBRARIES } = server.env;
    await member.append();
    await member.post(`blobs/${blobId(1)}/whole`, new Uint8Array(50));
    time.set(START + 2 * 86_400 - 1);
    await LIBRARIES.runAlarms();
    assert.equal((await member.get("devices")).status, 200);
    assert.equal((await other.sendCreate({ entitlement: await token(other.library) })).status, 201);
    await other.append();

    const held = holdAppend(server);
    const late = member.append();
    await held.reached;
    time.set(START + 2 * 86_400);
    let failures = 1;
    if (isR2) {
      server.env.BODIES.before = async (operation) => {
        if (operation === "list" && failures-- > 0) throw new Error("R2 is down");
      };
    }
    await LIBRARIES.runAlarms();
    assert.equal(stored(server), isR2 ? 3 : 1);
    held.release();
    await refusedWith(await late, "library_deleted");
    time.set(START + 2 * 86_400 + 3600);
    await LIBRARIES.runAlarms();
    assert.equal(stored(server), 1);
    assert.equal((await other.log()).length, 1);

    LIBRARIES.evict(member.library);
    for (const route of ["devices", "batches?after=0", "notifications", "status", `blobs/${blobId(1)}`]) {
      await refusedWith(await member.get(route), "library_deleted");
      const unsigned = new Request(`${ORIGIN}/v1/libraries/${member.library}/${route}`, { method: "PUT" });
      await refusedWith(await server.fetch(unsigned), "library_deleted");
    }
    const entitlement = await token(member.library);
    await refusedWith(await member.sendCreate({ entitlement }), "library_exists");
  });

  test("a library is over when its time is up, though its alarm was lost", async (t) => {
    const time = clock(t);
    const server = await serverWith({ LIBRARY_TTL_DAYS: "1" });
    const member = await Member.create(server);
    await member.append();
    member.storage.alarmAt = null;
    time.set(START + 86_400);
    const unsigned = () => server.fetch(new Request(`${ORIGIN}/v1/libraries/${member.library}/status`));
    await refusedWith(await member.append(), "library_deleted");
    await refusedWith(await unsigned(), "library_deleted");
    await refusedWith(await member.sendCreate({ entitlement: await token(member.library) }), "library_exists");
    // One that cannot be set does not change the answer.
    const { storage } = member;
    storage.alarmAt = null;
    storage.setAlarm = async () => {
      throw new Error("the spending limit is reached");
    };
    await refusedWith(await unsigned(), "library_deleted");
    delete storage.setAlarm;
    await refusedWith(await unsigned(), "library_deleted");
    // Those requests had the alarm set again, and it does its work.
    assert.notEqual(member.storage.alarmAt, null);
    await server.env.LIBRARIES.runAlarms();
    assert.equal(stored(server), 0);
    assert.equal(member.rows("SELECT count(*) AS n FROM sqlite_schema WHERE name = 'log'")[0].n, 0);
    await refusedWith(await unsigned(), "library_deleted");
    assert.equal(member.storage.alarmAt, null);
  });

  test("a create of its id sets a lost alarm again too, and one that is not lost stays", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith({ LIBRARY_TTL_DAYS: "1" }));
    const due = member.storage.alarmAt;
    time.set(START + 86_400 + 5);
    const stranger = new Member(member.server, member.library, await Device.generate(), member.recovery);
    for (const send of [() => stranger.sendCreate(), () => member.get("status")]) {
      member.storage.alarmAt = due;
      assert.equal((await send()).status >= 400, true);
      assert.equal(member.storage.alarmAt, due);
      member.storage.alarmAt = null;
      assert.equal((await send()).status >= 400, true);
      assert.equal(member.storage.alarmAt, Date.now());
    }
  });

  test("a library made before a table was added to the schema ends as any other", async (t) => {
    const time = clock(t);
    const member = await Member.create(await serverWith({ LIBRARY_TTL_DAYS: "1" }));
    await member.append();
    member.rows("DROP TABLE retirements");
    time.set(START + 86_400);
    await member.server.env.LIBRARIES.runAlarms();
    assert.equal(member.storage.alarmAt, null);
    assert.equal(member.rows("SELECT count(*) AS n FROM sqlite_schema WHERE name = 'log'")[0].n, 0);
    assert.equal(stored(member.server), 0);
  });

  test("an alarm that fails at any step is set again", async (t) => {
    const time = clock(t);
    const server = await serverWith({ LIBRARY_TTL_DAYS: "1" });
    const member = await Member.create(server);
    await member.append();
    time.set(START + 86_400);
    const { transactionSync } = member.storage;
    member.storage.transactionSync = () => {
      throw new Error("the daily limit is reached");
    };
    await server.env.LIBRARIES.runAlarms();
    delete member.storage.transactionSync;
    assert.equal(member.storage.transactionSync, transactionSync);
    assert.ok(member.storage.alarmAt > Date.now());
    time.set(START + 86_400 + 3600);
    await server.env.LIBRARIES.runAlarms();
    assert.equal(stored(server), 0);
  });

  test("a body past its limit is refused though its length is not stated", async () => {
    const member = await Member.create(await serverWith());
    const signed = await member.request("POST", "settled", new Uint8Array(70_000));
    let read = 0;
    const body = new ReadableStream({
      pull(controller) {
        read += 10_000;
        controller.enqueue(new Uint8Array(10_000));
      },
    });
    const endless = new Request(signed.url, { method: "POST", headers: signed.headers, body, duplex: "half" });
    await refusedWith(await member.server.fetch(endless), "too_large");
    assert.ok(read < 200_000, `${read}`);
  });

  // What only one store can do.

  if (isR2) {
    test("two uploads at once do not both take the last of the allowance", async (t) => {
      const member = await Member.create(await serverWith());
      limit(t, ALLOWANCE, "bytes", 100);
      const held = hold(member.server.env.BODIES, "put");
      const late = member.post(`blobs/${blobId(1)}/whole`, new Uint8Array(80));
      await held.reached;
      assert.equal((await member.post(`blobs/${blobId(2)}/whole`, new Uint8Array(80))).status, 200);
      held.release();
      await refusedWith(await late, "quota_exceeded");
      await refusedWith(await member.get(`blobs/${blobId(1)}`), "blob_not_found");
      assert.equal((await (await member.get("status")).json()).used_bytes, 80);
    });

    test("a chunk on its way when the blob is completed does not change it", async () => {
      const member = await Member.create(await serverWith());
      const path = `blobs/${blobId(1)}`;
      const [good, bad] = [new Uint8Array(50).fill(1), new Uint8Array(50).fill(2)];
      await member.post(path, { size: 50, chunks: 1 });
      await member.post(`${path}/chunks/0`, good);
      const held = hold(member.server.env.BODIES, "put");
      const late = member.post(`${path}/chunks/0`, bad);
      await held.reached;
      const digest = toHex(await sha256(await sha256(good)));
      assert.equal((await member.post(`${path}/complete`, { digest })).status, 200);
      held.release();
      await refusedWith(await late, "blob_mismatch");
      const read = new Uint8Array(await (await member.get(`${path}/chunks/0`)).arrayBuffer());
      assert.deepEqual(read, good);
      assert.equal(stored(member.server), 1);
    });

    test("a late copy of a complete blob's chunk leaves no object", async () => {
      const member = await Member.create(await serverWith());
      const path = `blobs/${blobId(1)}`;
      const bytes = new Uint8Array(50).fill(1);
      await member.post(path, { size: 50, chunks: 1 });
      await member.post(`${path}/chunks/0`, bytes);
      const held = hold(member.server.env.BODIES, "put");
      const late = member.post(`${path}/chunks/0`, bytes);
      await held.reached;
      const digest = toHex(await sha256(await sha256(bytes)));
      assert.equal((await member.post(`${path}/complete`, { digest })).status, 200);
      held.release();
      assert.equal((await late).status, 204);
      assert.equal(stored(member.server), 1);
    });

    test("a body changed on its way to R2 is not stored", async () => {
      const member = await Member.create(await serverWith());
      const { BODIES } = member.server.env;
      const { put } = BODIES;
      BODIES.put = (key, bytes, options) => {
        const changed = Uint8Array.from(bytes);
        changed[0] ^= 1;
        return put.call(BODIES, key, changed, options);
      };
      await refusedWith(await member.append(), "internal");
      BODIES.put = put;
      assert.deepEqual(await member.log(), []);
    });

    test("an object that R2 will not delete does not change the answer", async (t) => {
      const member = await Member.create(await serverWith());
      const { BODIES } = member.server.env;
      const isBroken = async (operation) => {
        if (operation === "delete") throw new Error("R2 is down");
      };
      const path = `blobs/${blobId(1)}`;
      await member.post(path, { size: 50, chunks: 1 });
      await member.post(`${path}/chunks/0`, new Uint8Array(50).fill(1));
      BODIES.before = isBroken;
      assert.equal((await member.post(`${path}/chunks/0`, new Uint8Array(50).fill(2))).status, 204);

      const envelope = await member.device.envelope(member.library);
      limit(t, LIMITS, "max_library_bytes", envelope.length + 10);
      const held = hold(BODIES, "put");
      const late = member.append();
      await held.reached;
      await member.append(envelope);
      BODIES.before = isBroken;
      held.release();
      await refusedWith(await late, "library_full");
    });

    test("an ended library's objects go though they fill many listings", async (t) => {
      const time = clock(t);
      const server = await serverWith({ LIBRARY_TTL_DAYS: "1" });
      const member = await Member.create(server);
      for (let i = 0; i < 7; i++) await member.append();
      server.env.BODIES.pageSize = 3;
      time.set(START + 86_400);
      await server.env.LIBRARIES.runAlarms();
      assert.equal(stored(server), 0);
    });

    test("a read under way when the library ends is answered library_deleted", async (t) => {
      const time = clock(t);
      const server = await serverWith({ LIBRARY_TTL_DAYS: "1" });
      const member = await Member.create(server);
      await member.append();
      const held = hold(server.env.BODIES, "get");
      const read = member.get("batches?after=0");
      await held.reached;
      time.set(START + 86_400);
      await server.env.LIBRARIES.runAlarms();
      held.release();
      await refusedWith(await read, "library_deleted");
    });

    test("a library keeps the store it was made with", async () => {
      const server = await serverWith();
      const member = await Member.create(server);
      await member.append();
      server.env.BODY_STORE = "durable-object";
      const other = await Member.create(server);
      for (const each of [member, other]) await each.append();
      assert.equal(server.env.BODIES.objects.size, 2);
      assert.equal(other.rows("SELECT count(*) AS n FROM bodies")[0].n, 1);
      assert.deepEqual([(await member.log()).length, (await other.log()).length], [2, 1]);
    });
  } else {
    test("a full chunk is kept in rows that fit any documented limit, and read back whole", async () => {
      const server = await serverWith();
      assert.equal(server.env.BODIES, undefined);
      const member = await Member.create(server);
      const seed = crypto.getRandomValues(new Uint8Array(65_521));
      const bytes = new Uint8Array(SEALED_CHUNK_LEN).map((_, i) => seed[i % seed.length]);
      const path = `blobs/${blobId(1)}`;
      assert.equal((await member.post(`${path}/whole`, bytes)).status, 200);
      const parts = member.rows("SELECT length(bytes) AS length FROM bodies ORDER BY part");
      assert.deepEqual(parts.map(({ length }) => length), [1 << 20, 1 << 20, 1 << 20, 1 << 20, 40]);
      member.server.env.LIBRARIES.evict(member.library);
      const read = new Uint8Array(await (await member.get(`${path}/chunks/0`)).arrayBuffer());
      assert.ok(Buffer.from(read).equals(Buffer.from(bytes)));
    });

    test("a body replaced leaves none of its rows, and one as long as a row takes one", async () => {
      const member = await Member.create(await serverWith());
      const lengths = () => member.rows("SELECT length(bytes) AS n FROM bodies ORDER BY part").map(({ n }) => n);
      const path = `blobs/${blobId(1)}`;
      await member.post(path, { size: SEALED_CHUNK_LEN, chunks: 1 });
      for (const fill of [1, 2]) {
        const chunk = new Uint8Array(SEALED_CHUNK_LEN).fill(fill);
        assert.equal((await member.post(`${path}/chunks/0`, chunk)).status, 204);
        assert.equal(lengths().length, 5);
      }
      member.rows("DELETE FROM bodies");
      const envelope = await member.device.envelope(member.library, new Uint8Array((1 << 20) - 128));
      assert.equal((await member.append(envelope)).status, 200);
      assert.deepEqual(lengths(), [1 << 20]);
    });

    test("a chunk that fails to replace another leaves the other as it was", async () => {
      const member = await Member.create(await serverWith());
      const path = `blobs/${blobId(1)}`;
      const [first, next] = [new Uint8Array(50).fill(1), new Uint8Array(50).fill(2)];
      await member.post(path, { size: 50, chunks: 1 });
      await member.post(`${path}/chunks/0`, first);
      const before = member.rows("SELECT key FROM bodies");
      // The last thing the transaction does is to drop the body that was replaced.
      const mend = breakStatement(member, "DELETE FROM bodies");
      await refusedWith(await member.post(`${path}/chunks/0`, next), "internal");
      mend();
      assert.deepEqual(member.rows("SELECT key FROM bodies"), before);
      const { have } = await (await member.post(path, { size: 50, chunks: 1 })).json();
      assert.equal(have[0].sha256, toHex(await sha256(first)));
      assert.equal((await (await member.get("status")).json()).used_bytes, 50);
    });
  }
}
