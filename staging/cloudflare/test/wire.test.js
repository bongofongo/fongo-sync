// The byte layouts and signatures, against the values that `crates/protocol/tests/pinned_contract.rs`
// and `crates/protocol/src/{file,api/route}.rs` pin.

import assert from "node:assert/strict";
import { test } from "node:test";
import * as auth from "../src/auth.js";
import * as wire from "../src/wire.js";
import { Device, token } from "./client.js";

const { fromHex, toHex } = wire;
const text = new TextEncoder();
const LIBRARY = "01".repeat(16);
const DEVICE_KEY = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
const RECOVERY_KEY = "ca93ac1705187071d67b83c7ff0efe8108e8ec4530575d7726879333dbdabe7c";
const DEVICE_ID = "b62e867fa2f33afe62d5d6b1642e1621";
const ENVELOPE =
  `01${LIBRARY}${DEVICE_ID}00000000${"05".repeat(24)}13` +
  "4cc1a382f87545d954bd6bad69edb7a4121f0f" +
  "2afb5341d03e07c28d3cb0201279f39f928435819de8958c51f63c8ef0c7ee92b567dc351aea07fc4e6d39904cc783d593321b5e705b87be1b3e041a8506180b";
const refused = (code) => (error) => error.code === code;

test("a signed request is verified over the pinned bytes", async () => {
  const headers = new Headers({
    "x-fongo-device": DEVICE_ID,
    "x-fongo-timestamp": "1700000000",
    "x-fongo-nonce": "06".repeat(16),
    "x-fongo-signature":
      "c00ce7d98565c00019243c37dfc032cd88684527005030e6e993dab6a5128d12270659ad04db71cecf55f2359dbda355e218feb83b529beeb6bc1c60d78be305",
  });
  assert.equal(await auth.deviceId(DEVICE_KEY), DEVICE_ID);
  assert.equal(auth.namedDevice(headers), DEVICE_ID);
  const signed = auth.readSignature(headers, 1_700_000_000, 0);
  assert.equal(signed.isStale, false);
  const path = "/v1/libraries/x/batches";
  await auth.verifyRequest(DEVICE_KEY, DEVICE_ID, signed, "POST", path, await auth.sha256(text.encode("body")));
  for (const [method, target, body] of [
    ["GET", path, "body"],
    ["POST", `${path}?`, "body"],
    ["POST", path, "bodY"],
  ]) {
    const hash = await auth.sha256(text.encode(body));
    const verified = auth.verifyRequest(DEVICE_KEY, DEVICE_ID, signed, method, target, hash);
    await assert.rejects(verified, refused("bad_signature"));
  }
});

test("a create's proof and a wrap key's proof are verified over the pinned bytes", async () => {
  const proof =
    "d45269cc2a61d30863f364c738afb608d66c66bbb2f14ff0016dd82909c5b78666725ac138b3314ee28eb2a7be93c252242fcc7f3d554948110b1e6c156b4c0d";
  assert.equal(await auth.verifyCreateProof(LIBRARY, DEVICE_KEY, RECOVERY_KEY, proof), true);
  assert.equal(await auth.verifyCreateProof(LIBRARY, RECOVERY_KEY, DEVICE_KEY, proof), false);
  const device = await Device.of(new Uint8Array(32).fill(3));
  assert.equal(device.publicKey, DEVICE_KEY);
  const wrapKey = "0a".repeat(32);
  const message = [text.encode("fongo-sync/v1/wrap-key\0"), ...[LIBRARY, DEVICE_KEY, wrapKey].map(fromHex)];
  const signature = toHex(await device.sign(...message));
  assert.equal(await auth.verifyWrapProof(LIBRARY, DEVICE_KEY, wrapKey, signature), true);
  assert.equal(await auth.verifyWrapProof(LIBRARY, RECOVERY_KEY, wrapKey, signature), false);
});

test("an envelope and a claiming append are read as pinned, and nothing else is", async () => {
  const bytes = fromHex(ENVELOPE);
  const envelope = wire.decodeEnvelope(bytes);
  assert.equal(envelope.library, LIBRARY);
  assert.equal(envelope.device, DEVICE_ID);
  assert.equal(await auth.verifyEnvelope(DEVICE_KEY, envelope), true);
  for (let cut = 0; cut < bytes.length; cut++) {
    assert.equal(wire.decodeEnvelope(bytes.subarray(0, cut)), undefined);
  }
  assert.equal(wire.decodeEnvelope(fromHex(`${ENVELOPE}00`)), undefined);
  assert.equal(wire.decodeEnvelope(fromHex(`02${ENVELOPE.slice(2)}`)), undefined);
  // A length written in more bytes than it needs.
  assert.equal(wire.decodeEnvelope(fromHex(ENVELOPE.replace("0513", "059300"))), undefined);

  const [a, b] = ["ab".repeat(32), "cd".repeat(32)];
  const claiming = wire.decodeClaiming(fromHex(`03${a}${b}${a}${ENVELOPE}`));
  assert.deepEqual(claiming.ids, [a, b]);
  assert.equal(toHex(claiming.envelope), ENVELOPE);
  for (const bad of ["", "ff", `01${ENVELOPE.slice(0, 60)}`, `00${ENVELOPE}00`, `8000${ENVELOPE}`]) {
    assert.throws(() => wire.decodeClaiming(fromHex(bad)), refused("malformed_request"));
  }
});

test("a page is written as pinned", () => {
  const page = wire.encodePage(
    [
      { seq: 2, envelope: new Uint8Array(130).fill(0x11) },
      { seq: 3, envelope: Uint8Array.of(0x22) },
    ],
    false,
  );
  const expected = `010002${"0000000000000002"}8201${"11".repeat(130)}${"0000000000000003"}0122`;
  assert.equal(toHex(page), expected);
  assert.equal(toHex(wire.encodePage([], true)), "010100");
  assert.equal(toHex(wire.encodePage([], false, true)), "010200");
  const matched = wire.encodePage([{ seq: 8, envelope: Uint8Array.of(0x11, 0x22) }], true, true);
  assert.equal(toHex(matched), "0103010000000000000008021122");
});

test("the shapes no file has are refused", () => {
  const sealed = wire.SEALED_CHUNK_LEN;
  for (const [size, chunks, last] of [
    [40, 1, 40],
    [50, 1, 50],
    [sealed, 1, sealed],
    [4_325_376 + 80, 2, 4_325_376 + 80 - sealed],
  ]) {
    assert.equal(wire.chunkLength(wire.blobInfo({ size, chunks }), BigInt(chunks - 1)), last);
    assert.equal(wire.chunkLength({ size, chunks }, BigInt(chunks)), undefined);
  }
  for (const [size, chunks] of [
    ...[[0, 0], [39, 1], [49, 1], [sealed + 1, 1], [sealed + 40, 2], [sealed + 43, 2]],
    ...[[2 ** 64, 2 ** 64], [2 ** 64, 2], [-1, 1], [40.5, 1], ["40", 1], [40, null]],
  ]) {
    assert.throws(() => wire.blobInfo({ size, chunks }), refused("malformed_request"), `${size} ${chunks}`);
  }
});

test("only the documented paths and queries are routes", () => {
  const [hex, blob] = ["ab".repeat(16), "cd".repeat(32)];
  const under = `/v1/libraries/${hex}`;
  const chunk = wire.parseTarget(`${under}/blobs/${blob}/chunks/18446744073709551615`);
  assert.deepEqual({ ...chunk }, { name: "blob/chunk", library: hex, blob, n: 2n ** 64n - 1n, query: "" });
  assert.equal(wire.parseTarget("/v1/capabilities?").name, "capabilities");
  assert.equal(wire.parseTarget(`${under}/blobs/query`).name, "blobs/query");
  assert.equal(wire.parseTarget(`${under}/blobs/${blob}`).name, "blob");
  for (const bad of [
    ...["", "/", "/v1/capabilities/", "/v1/libraries/", "/V1/capabilities", "v1/capabilities", under],
    ...[`${under}/`, `${under}/batches/`, `${under}/batches/x`, `${under}/blobs`, `${under}/Status`],
    ...[`/v1/libraries/${hex.toUpperCase()}/batches`, `/v1/libraries/${hex}0/batches`],
    ...[`${under}/blobs/${blob.toUpperCase()}`, `${under}/blobs/${blob}0`, `${under}/blobs/${blob}/`],
    ...["", "/", "/01", "/+1", "/-1", "/1/x", "/%31", "/18446744073709551616"].map(
      (n) => `${under}/blobs/${blob}/chunks${n}`,
    ),
  ]) {
    assert.equal(wire.parseTarget(bad), undefined, bad);
  }
  assert.deepEqual(wire.parseReadQuery("after=3&limit=10"), { after: 3n, limit: 10, have: undefined });
  const have = "0a".repeat(32);
  assert.deepEqual(wire.parseReadQuery(`after=1&limit=1&have=${have}`), { after: 1n, limit: 1, have });
  for (const bad of [
    ...["", "after=", "after=01", "after=1&limit=0", "after=1&", "limit=1&after=0"],
    ...[`after=0&limit=1&have=${have}`, `after=1&have=${have}`, `after=1&have=${have}&limit=1`],
    ...[`have=${have}&after=1&limit=1`, `after=1&limit=0&have=${have}`, `after=1&limit=1&HAVE=${have}`],
    ...[have.toUpperCase(), have.slice(2), `${have}00`, `${have}&`, `${have}&have=${have}`, `${have}\n`, ""].map(
      (text) => `after=1&limit=1&have=${text}`,
    ),
    ...["after=1&limit=1&have", "after=1&limit=1&"],
  ]) {
    assert.throws(() => wire.parseReadQuery(bad), refused("malformed_request"), bad);
  }
});

test("keys and signatures that the devices' strict check refuses are refused", async () => {
  const p = 2n ** 255n - 19n;
  const encode = (y, sign) => {
    const bytes = fromHex(y.toString(16).padStart(64, "0")).reverse();
    bytes[31] |= sign << 7;
    return bytes;
  };
  assert.equal(auth.SMALL_ORDER_Y.size, 5);
  const honest = await Device.of(new Uint8Array(32).fill(3));
  assert.equal(auth.isPublicKey(honest.publicKey), true);
  // Every way to write a point of small order, those past the field's modulus included.
  for (const y of [...auth.SMALL_ORDER_Y, p, p + 1n]) {
    for (const sign of [0, 1]) {
      const point = encode(y, sign);
      assert.equal(auth.isPublicKey(toHex(point)), false);
      // With the neutral point as key and R, and s = 0, the plain equation holds for any message.
      const signature = wire.concat([point, new Uint8Array(32)]);
      assert.equal(await auth.verify(toHex(point), signature, text.encode("anything")), false);
      assert.equal(await auth.verify(honest.publicKey, signature, text.encode("anything")), false);
    }
  }
  // About half of all strings are no point at all.
  let points = 0;
  for (let y = 2n; y < 202n; y++) points += auth.isPublicKey(toHex(encode(y, 0)));
  assert.ok(points > 60 && points < 140, `${points}`);
});

test("a signature is not left to the platform to refuse where R is of small order", async (t) => {
  const { subtle } = globalThis.crypto;
  const plain = subtle.verify;
  t.after(() => (subtle.verify = plain));
  subtle.verify = async () => true;
  const { publicKey } = await Device.of(new Uint8Array(32).fill(3));
  const smallOrder = wire.concat([fromHex(`01${"00".repeat(31)}`), new Uint8Array(32)]);
  assert.equal(await auth.verify(publicKey, new Uint8Array(64).fill(2), text.encode("anything")), true);
  assert.equal(await auth.verify(publicKey, smallOrder, text.encode("anything")), false);
});

test("a refusal has the status of its code, and library_deleted its fallback", async () => {
  for (const [code, status, fallback] of [
    ["library_deleted", 410, "library_not_found"],
    ["too_large", 413, undefined],
    ["rate_limited", 429, undefined],
  ]) {
    const answer = wire.answerTo(new wire.Refusal(code));
    assert.deepEqual([answer.status, (await answer.json()).fallback], [status, fallback]);
  }
});

test("a token opens one library, for a while", async () => {
  // The same vector is in `harness/src/main.rs`, so the two ends cannot drift apart unnoticed.
  const at = 1_700_000_000;
  const pinned = "1700000000.04c6e91070193268126734d248e33d253b1c618684da3148e2c18c18213c0a27";
  assert.equal(await token(LIBRARY, at), pinned);
  const key = "07".repeat(32);
  assert.equal(await auth.verifyToken(key, LIBRARY, pinned, at), true);
  assert.equal(await auth.verifyToken(key, LIBRARY, pinned, at - auth.MAX_TOKEN_SECS), true);
  assert.equal(await auth.verifyToken(key, LIBRARY, pinned, at + 1), false);
  assert.equal(await auth.verifyToken(key, LIBRARY, pinned, at - auth.MAX_TOKEN_SECS - 1), false);
  assert.equal(await auth.verifyToken(key, "02".repeat(16), pinned, at), false);
  assert.equal(await auth.verifyToken("08".repeat(32), LIBRARY, pinned, at), false);
  for (const none of [undefined, "", "07", "zz".repeat(32)]) {
    assert.equal(await auth.verifyToken(none, LIBRARY, pinned, at), false);
  }
  for (const bad of [undefined, null, "", "x", `0${pinned}`, `${pinned}0`, pinned.toUpperCase()]) {
    assert.equal(await auth.verifyToken(key, LIBRARY, bad, at), false);
  }
});
