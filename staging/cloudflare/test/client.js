// A device for the tests: it signs and seals as `crates/protocol` does, apart from encryption,
// which no server can see. The real client is run against the server by `harness`.

import { webcrypto as crypto } from "node:crypto";
import { concat, toHex } from "../src/wire.js";
import { deviceId, sha256 } from "../src/auth.js";

export const ORIGIN = "http://staging.test";
export const CREATE_KEY = "07".repeat(32);

/** Lets `limits[name]` be `value` for one test. */
export function limit(t, limits, name, value) {
  const before = limits[name];
  limits[name] = value;
  t.after(() => (limits[name] = before));
}

export const soon = () => new Promise((resolve) => setTimeout(resolve, 30));

const text = new TextEncoder();
const random = (n) => crypto.getRandomValues(new Uint8Array(n));
const hexBytes = (hex) => Uint8Array.from(Buffer.from(hex, "hex"));
const now = () => Math.floor(Date.now() / 1000);

function u64(value) {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, BigInt(value));
  return out;
}

export async function token(library, expires = now() + 3600, createKey = CREATE_KEY) {
  const algorithm = { name: "HMAC", hash: "SHA-256" };
  const key = await crypto.subtle.importKey("raw", hexBytes(createKey), algorithm, false, ["sign"]);
  const label = text.encode("fongo-sync/staging-test/v1/create\0");
  const mac = await crypto.subtle.sign("HMAC", key, concat([label, hexBytes(library), u64(expires)]));
  return `${expires}.${toHex(new Uint8Array(mac))}`;
}

/** A wrap key for `device` in `library`, with the proof that `device`, or `signer`, gives of it. */
export async function proveWrap(library, device, signer = device) {
  const key = "0a".repeat(32);
  const label = text.encode("fongo-sync/v1/wrap-key\0");
  const proof = await signer.sign(label, ...[library, device.publicKey, key].map(hexBytes));
  return { wrap_key: key, wrap_proof: toHex(proof) };
}

export class Device {
  static async generate() {
    return Device.of(random(32));
  }

  static async of(seed) {
    const pkcs8 = concat([hexBytes("302e020100300506032b657004220420"), seed]);
    const key = await crypto.subtle.importKey("pkcs8", pkcs8, "Ed25519", true, ["sign"]);
    const { x } = await crypto.subtle.exportKey("jwk", key);
    const device = new Device();
    device.key = key;
    device.publicKey = toHex(Uint8Array.from(Buffer.from(x, "base64url")));
    device.id = await deviceId(device.publicKey);
    return device;
  }

  async sign(...parts) {
    return new Uint8Array(await crypto.subtle.sign("Ed25519", this.key, concat(parts)));
  }

  /** A signed request, which may be sent more than once with `clone()`. */
  async request(method, target, body, { at = now(), nonce = toHex(random(16)) } = {}) {
    let bytes = body ?? new Uint8Array();
    if (!(bytes instanceof Uint8Array)) bytes = text.encode(JSON.stringify(bytes));
    const [verb, path] = [text.encode(method), text.encode(target)];
    const signature = await this.sign(
      ...[text.encode("fongo-sync/v1/request\0"), hexBytes(this.id)],
      ...[u64(verb.length), verb, u64(path.length), path],
      ...[await sha256(bytes), u64(at), hexBytes(nonce)],
    );
    return new Request(ORIGIN + target, {
      method,
      headers: {
        "x-fongo-device": this.id,
        "x-fongo-timestamp": String(at),
        "x-fongo-nonce": nonce,
        "x-fongo-signature": toHex(signature),
      },
      ...(method === "POST" && { body: bytes }),
    });
  }

  /** An envelope for `library` holding `ciphertext`, random unless given. */
  async envelope(library, ciphertext = random(40)) {
    const length = [];
    let left = ciphertext.length;
    for (; left >= 0x80; left >>= 7) length.push((left & 0x7f) | 0x80);
    const unsigned = concat([
      ...[Uint8Array.of(1), hexBytes(library), hexBytes(this.id), new Uint8Array(4), random(24)],
      ...[Uint8Array.from([...length, left]), ciphertext],
    ]);
    return concat([unsigned, await this.sign(text.encode("fongo-sync/v1/envelope\0"), unsigned)]);
  }
}

/** A library's first device, its recovery key, and requests under the library's path. */
export class Member {
  constructor(server, library, device, recovery) {
    Object.assign(this, { server, library, device, recovery });
  }

  static async start(server) {
    return new Member(server, toHex(random(16)), await Device.generate(), await Device.generate());
  }

  static async create(server) {
    const member = await Member.start(server);
    const answer = await member.sendCreate({ entitlement: await token(member.library) });
    if (answer.status !== 201) throw new Error(`the create was answered ${answer.status}`);
    return member;
  }

  async sendCreate(fields = {}) {
    const { library, device, recovery } = this;
    const proof = await device.sign(
      text.encode("fongo-sync/v1/create-library\0"),
      ...[library, device.publicKey, recovery.publicKey].map(hexBytes),
    );
    const keys = { device_key: device.publicKey, recovery_key: recovery.publicKey };
    const body = { library, ...keys, proof: toHex(proof), ...fields };
    return this.server.fetch(await device.request("POST", "/v1/libraries", body));
  }

  /** The same library, seen by another device. */
  as(device) {
    return new Member(this.server, this.library, device, this.recovery);
  }

  async join() {
    const device = await Device.generate();
    const answer = await this.post("devices", { device_key: device.publicKey });
    if (answer.status !== 201) throw new Error(`the add was answered ${answer.status}`);
    return this.as(device);
  }

  request(method, route, body, options) {
    return this.device.request(method, `/v1/libraries/${this.library}/${route}`, body, options);
  }

  async get(route, options) {
    return this.server.fetch(await this.request("GET", route, undefined, options));
  }

  async post(route, body, options) {
    return this.server.fetch(await this.request("POST", route, body, options));
  }

  async append(envelope) {
    return this.post("batches", envelope ?? (await this.device.envelope(this.library)));
  }

  /** The numbers and envelopes of the whole log. */
  async log() {
    const batches = [];
    for (;;) {
      const answer = await this.get(`batches?after=${batches.length}`);
      if (answer.status !== 200) throw new Error(`the read was answered ${answer.status}`);
      const page = new Uint8Array(await answer.arrayBuffer());
      let at = 3;
      for (let left = page[2]; left > 0; left--) {
        const seq = Number(new DataView(page.buffer, at).getBigUint64(0));
        let [length, shift] = [0, 0];
        for (at += 8; ; shift += 7) {
          const byte = page[at++];
          length += (byte & 0x7f) << shift;
          if (byte < 0x80) break;
        }
        batches.push({ seq, envelope: toHex(page.subarray(at, at + length)) });
        at += length;
      }
      if (!page[1]) return batches;
    }
  }

  get storage() {
    return this.server.env.LIBRARIES.storages.get(this.library);
  }

  rows(query, ...values) {
    return this.storage.sql.exec(query, ...values).toArray();
  }
}

/** Fails unless `answer` is the refusal `code`. */
export async function refusedWith(answer, code) {
  const body = await answer.text();
  if (answer.status < 400 || JSON.parse(body).code !== code) {
    throw new Error(`expected ${code}, got ${answer.status} ${body.slice(0, 200)}`);
  }
}
