// How bodies arrive, apart from the server: what is held of them, for how long, and what becomes of
// the rest of one that is refused.

import assert from "node:assert/strict";
import { test } from "node:test";
import { Claim, Share } from "../src/memory.js";
import { LEFTOVER, LIMITS, PATIENCE, SEALED_CHUNK_LEN, discard, kindOf, longestBody, readBody } from "../src/wire.js";
import { ORIGIN, limit, soon } from "./client.js";

const long = { ms: 60_000 };
const refused = (code) => (error) => error.code === code;

/** A POST whose body is `parts`, and then ends unless `isOpen`. `seen` tells what was taken of it. */
function post(parts, { isOpen = false, headers } = {}) {
  const seen = { bytes: 0, isCancelled: false };
  const left = [...parts];
  const body = new ReadableStream(
    {
      pull(controller) {
        if (left.length === 0) return isOpen ? new Promise(() => {}) : controller.close();
        const part = new Uint8Array(left.shift());
        seen.bytes += part.length;
        controller.enqueue(part);
      },
      cancel: () => void (seen.isCancelled = true),
    },
    { highWaterMark: 0 },
  );
  return { request: new Request(ORIGIN, { method: "POST", headers, body, duplex: "half" }), seen };
}

/** A POST whose body never ends and brings a byte every few milliseconds, until it is cancelled. */
function trickle(t) {
  let timer;
  t.after(() => clearInterval(timer));
  const body = new ReadableStream({
    start: (controller) => void (timer = setInterval(() => controller.enqueue(new Uint8Array(1)), 5)),
    cancel: () => clearInterval(timer),
  });
  return new Request(ORIGIN, { method: "POST", body, duplex: "half" });
}

/** A claim that also adds up what it takes. */
function counted() {
  const claim = new Claim();
  const taken = [];
  claim.take = (bytes) => taken.push(bytes);
  return { claim, taken };
}

test("each kind of body has the time and memory that README.md states", () => {
  const [KiB, MiB] = [1 << 10, 1 << 20];
  assert.deepEqual(PATIENCE, {
    tiny: { ms: 10_000, library: MiB, isolate: 2 * MiB },
    small: { ms: 10_000, library: 2 * MiB, isolate: 4 * MiB },
    create: { ms: 10_000, isolate: 4 * MiB },
    envelope: { ms: 30_000, library: 12 * MiB, isolate: 18 * MiB },
    chunk: { ms: 120_000, library: 34 * MiB, isolate: 40 * MiB },
  });
  assert.deepEqual(LEFTOVER, { bytes: 8 * MiB, ms: 2_000, quietMs: 250 });
  const of = (name) => [longestBody({ name }, "POST"), kindOf(longestBody({ name }, "POST"))];
  for (const name of ["devices", "devices/remove", "settled", "blob", "blob/complete"]) {
    assert.deepEqual(of(name), [KiB, "tiny"], name);
  }
  for (const name of ["blobs/query", "blobs/claim", "blobs/retire"]) {
    assert.deepEqual(of(name), [1024 + 67 * LIMITS.max_query_ids, "small"], name);
  }
  assert.deepEqual(of("entitlement"), [64 * KiB, "small"]);
  for (const name of ["batches", "batches/claiming"]) assert.equal(of(name)[1], "envelope");
  for (const name of ["blob/chunk", "blob/whole"]) assert.deepEqual(of(name), [SEALED_CHUNK_LEN, "chunk"]);
  // Every device may send a full one at once.
  assert.ok(PATIENCE.chunk.library >= LIMITS.max_devices * SEALED_CHUNK_LEN);
  assert.ok(PATIENCE.envelope.library >= LIMITS.max_devices * longestBody({ name: "batches/claiming" }, "POST"));
});

test("a body may be as long as its limit, whether or not its length is stated", async () => {
  const stated = (length) => ({ headers: { "content-length": String(length) } });
  assert.equal((await readBody(post([100], stated(100)).request, 100, long, new Claim())).length, 100);
  assert.equal((await readBody(post([100]).request, 100, long, new Claim())).length, 100);
  await assert.rejects(readBody(post([101]).request, 100, long, new Claim()), refused("too_large"));
  // What is known from the stated length is not waited for.
  const { request, seen } = post([50], { ...stated(101), isOpen: true });
  await assert.rejects(readBody(request, 100, long, new Claim()), refused("too_large"));
  assert.equal(seen.bytes, 0);
});

test("a body in many small parts is held as one piece", async () => {
  const bytes = crypto.getRandomValues(new Uint8Array(60_000));
  let sent = 0;
  const body = new ReadableStream({
    pull(controller) {
      if (sent === bytes.length) controller.close();
      else controller.enqueue(bytes.subarray(sent, ++sent));
    },
  });
  const { claim, taken } = counted();
  const request = new Request(ORIGIN, { method: "POST", body, duplex: "half" });
  assert.deepEqual(await readBody(request, 64 << 10, long, claim), bytes);
  const held = taken.reduce((sum, part) => sum + part, 0);
  assert.ok(taken.length < 10 && held >= bytes.length && held <= 64 << 10, `${taken}`);
});

test("memory is counted before it is taken, and never much more than has come", async () => {
  const first = counted();
  await readBody(post([1024, 1, 1023, 1]).request, 64 << 10, long, first.claim);
  assert.deepEqual(first.taken, [1024, 1024, 2048]);
  for (const length of [1, 5000, (2 << 20) + 1, SEALED_CHUNK_LEN]) {
    const { claim, taken } = counted();
    await readBody(post([length]).request, SEALED_CHUNK_LEN, long, claim);
    const held = taken.reduce((sum, part) => sum + part, 0);
    const spare = Math.min(64 << 10, Math.max(length, 1024));
    assert.ok(held >= length && held <= Math.min(length + spare, SEALED_CHUNK_LEN), `${length}: ${held}`);
  }
});

test("the deadline is for the whole body, not for each part", async (t) => {
  await assert.rejects(readBody(trickle(t), 1 << 20, { ms: 100 }, new Claim()), refused("rate_limited"));
});

test("a body given up on is cancelled at its source", async () => {
  for (const [parts, ms, code] of [[[50, 51], 60_000, "too_large"], [[50], 30, "rate_limited"]]) {
    const { request, seen } = post(parts, { isOpen: true });
    await assert.rejects(readBody(request, 100, { ms }, new Claim()), refused(code));
    await soon();
    assert.equal(seen.isCancelled, true, code);
  }
});

test("no timer is left once a body has been read", async () => {
  const timers = () => process.getActiveResourcesInfo().filter((name) => name === "Timeout").length;
  const before = timers();
  await readBody(post([5]).request, 100, long, new Claim());
  await discard(post([5]).request);
  await assert.rejects(readBody(post([101]).request, 100, long, new Claim()), refused("too_large"));
  assert.equal(timers(), before);
});

test("the body of a refused request is read and dropped, so much of it and no more", async () => {
  const whole = post([1 << 20, 1 << 20]);
  await discard(whole.request);
  assert.deepEqual(whole.seen, { bytes: 2 << 20, isCancelled: false });
  // One that was read, or has none, is left alone.
  await discard(whole.request);
  await discard(new Request(ORIGIN));
  const longer = post(Array(40).fill(1 << 20));
  await discard(longer.request);
  await soon();
  assert.deepEqual(longer.seen, { bytes: LEFTOVER.bytes + (1 << 20), isCancelled: true });
});

test("a refused body is waited for only briefly while nothing comes, and not long if it does", async (t) => {
  // A test's own time limit is what fails here: neither of these ends by itself.
  limit(t, LEFTOVER, "ms", 3_600_000);
  limit(t, LEFTOVER, "quietMs", 50);
  const { request, seen } = post([10, 10], { isOpen: true });
  await discard(request);
  assert.deepEqual(seen, { bytes: 20, isCancelled: true });

  LEFTOVER.quietMs = 3_600_000;
  LEFTOVER.ms = 50;
  await discard(trickle(t));
  // A sender that goes away is no fault of the server's.
  const gone = new ReadableStream({ pull: (controller) => controller.error(new Error("gone")) });
  await discard(new Request(ORIGIN, { method: "POST", body: gone, duplex: "half" }));
});

test("where a share is full the oldest body still arriving gives way", (t) => {
  limit(t, PATIENCE.tiny, "library", 3000);
  const share = new Share("tiny", "library");
  const dropped = [];
  const claim = (name) => Object.assign(new Claim(share), { onDrop: () => dropped.push(name) });
  const [a, b, c, d] = ["a", "b", "c", "d"].map(claim);
  for (const each of [a, b, c]) each.take(1000);
  assert.deepEqual(dropped, []);
  d.take(1);
  assert.deepEqual(dropped, ["a"]);
  assert.throws(() => a.take(1000), refused("rate_limited"));
  assert.deepEqual(dropped, ["a"]);
  // One that grows does not make way for itself, though it is the oldest.
  b.take(1000);
  assert.deepEqual(dropped, ["a", "c"]);
  // One that has arrived stays, and with nobody else to give way the newcomer is refused.
  b.arrived();
  assert.throws(() => d.take(1000), refused("rate_limited"));
  assert.deepEqual(dropped, ["a", "c"]);
  // What is given back is given back once.
  for (let i = 0; i < 2; i++) b.release();
  d.take(2999);
  assert.throws(() => claim("e").take(3001), refused("rate_limited"));
  assert.deepEqual(dropped, ["a", "c", "d"]);
});

test("a body counts in every share it is given, and is dropped from all", (t) => {
  limit(t, PATIENCE.tiny, "library", 2000);
  limit(t, PATIENCE.tiny, "isolate", 3000);
  const isolate = new Share("tiny", "isolate");
  const dropped = [];
  const claim = (share, name) => Object.assign(new Claim(share, isolate), { onDrop: () => dropped.push(name) });
  const [one, other] = [new Share("tiny", "library"), new Share("tiny", "library")];
  claim(one, "a").take(2000);
  claim(other, "b").take(1000);
  claim(other, "c").take(1000);
  assert.deepEqual(dropped, ["a"]);
  claim(one, "d").take(1000);
  claim(one, "e").take(1000);
  assert.deepEqual(dropped, ["a", "b"]);
});

test("a body that has to give way is refused at once", async (t) => {
  limit(t, PATIENCE.tiny, "library", 1024);
  const share = new Share("tiny", "library");
  const { request, seen } = post([10], { isOpen: true });
  const first = readBody(request, 1024, long, new Claim(share));
  const outcome = assert.rejects(first, refused("rate_limited"));
  await soon();
  assert.equal((await readBody(post([10]).request, 1024, long, new Claim(share))).length, 10);
  await outcome;
  await soon();
  assert.equal(seen.isCancelled, true);
});
