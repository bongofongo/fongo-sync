// Where the bodies of envelopes and chunks are kept: in R2, or in the library's own Durable Object
// beside everything else. `BODY_STORE` chooses for each new library, which then keeps its store.
//
// The two differ in when a body is stored. R2 is outside the object's transactions, so a body goes
// there first (`stage`) and is deleted if the transaction then refuses it (`discard`). The object's
// own SQLite takes the body in the same transaction as the row that names it (`insert`, `remove`),
// so neither can be there without the other. Each store does nothing in the other's steps.

import { concat, toHex } from "./wire.js";

export const R2 = "r2";
export const DURABLE_OBJECT = "durable-object";

/**
 * The longest BLOB in one row. A chunk is a little over 4 MiB, and Cloudflare documents 8 MB a row
 * for Durable Objects; but D1 and older Durable Object limits are 2 MB, and this fits them all.
 */
const PART = 1 << 20;

/** The store new libraries get. A deployment that names none, or R2 without a bucket, has none. */
export function storeFor(env) {
  if (env.BODY_STORE === DURABLE_OBJECT) return DURABLE_OBJECT;
  if (env.BODY_STORE === R2 && env.BODIES) return R2;
  throw new Error("BODY_STORE is neither durable-object nor r2 with a bucket bound");
}

export function bodiesIn(store, env, storage) {
  return store === R2 ? new BucketBodies(env.BODIES) : new OwnBodies(storage.sql);
}

class BucketBodies {
  constructor(bucket) {
    this.bucket = bucket;
  }

  async stage(key, bytes, hash) {
    await this.bucket.put(key, bytes, { sha256: toHex(hash) });
  }

  insert() {}

  remove() {}

  async discard(key) {
    try {
      await this.bucket.delete(key);
    } catch (error) {
      console.error("an unused object was left behind:", error?.message);
    }
  }

  /** The body, or undefined where there is none. */
  async load(key) {
    const stored = await this.bucket.get(key);
    return stored ? new Uint8Array(await stored.arrayBuffer()) : undefined;
  }

  /** How long the body is, without reading it, or undefined where there is none. */
  async size(key) {
    return (await this.bucket.head(key))?.size;
  }

  /** Deletes every body of `library`. It may be run again after a failure. */
  async clear(library) {
    let cursor;
    do {
      const page = await this.bucket.list({ prefix: `${library}/`, cursor });
      const keys = page.objects.map((object) => object.key);
      if (keys.length > 0) await this.bucket.delete(keys);
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
  }
}

class OwnBodies {
  constructor(sql) {
    this.sql = sql;
  }

  async stage() {}

  insert(key, bytes) {
    for (let at = 0; at < bytes.length; at += PART) {
      // A copy of its own: the API takes a whole ArrayBuffer.
      const part = bytes.slice(at, at + PART).buffer;
      this.sql.exec("INSERT INTO bodies VALUES (?, ?, ?)", key, at / PART, part).toArray();
    }
  }

  remove(key) {
    this.sql.exec("DELETE FROM bodies WHERE key = ?", key).toArray();
  }

  async discard() {}

  async load(key) {
    const parts = this.sql.exec("SELECT bytes FROM bodies WHERE key = ? ORDER BY part", key).toArray();
    return parts.length > 0 ? concat(parts.map(({ bytes }) => new Uint8Array(bytes))) : undefined;
  }

  async size(key) {
    const query = "SELECT sum(length(bytes)) AS size FROM bodies WHERE key = ?";
    return this.sql.exec(query, key).toArray()[0].size ?? undefined;
  }

  /** Nothing is left to delete: the table went with the library's others. */
  async clear() {}
}
