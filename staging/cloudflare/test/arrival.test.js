// How bodies arrive, apart from the server: what becomes of one that is refused.

import assert from "node:assert/strict";
import { test } from "node:test";
import { LEFTOVER, discard } from "../src/wire.js";
import { ORIGIN, limit, soon } from "./client.js";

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
