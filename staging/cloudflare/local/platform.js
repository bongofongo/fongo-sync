// Stand-ins for the parts of Cloudflare the server uses, for tests on a computer with Node alone.
// They follow the documented behaviour, over Node's own SQLite; they are not workerd, and what
// they cannot show is listed in README.md.

import { registerHooks } from "node:module";
import { DatabaseSync } from "node:sqlite";
import { createHash } from "node:crypto";

const DURABLE_OBJECT = "class DurableObject { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }";
registerHooks({
  resolve: (name, context, next) =>
    name === "cloudflare:workers"
      ? { url: `data:text/javascript,export ${encodeURIComponent(DURABLE_OBJECT)}`, shortCircuit: true }
      : next(name, context),
});

/** An R2 bucket in memory. `before` may be set to run, and wait or throw, before an operation. */
export class Bucket {
  objects = new Map();
  counts = { put: 0, get: 0, head: 0, list: 0, delete: 0 };
  pageSize = 1000;
  before = async (_operation, _key) => {};

  async #called(operation, key) {
    this.counts[operation]++;
    await this.before(operation, key);
  }

  async put(key, bytes, { sha256 } = {}) {
    const stored = Uint8Array.from(bytes);
    await this.#called("put", key);
    if (sha256 && createHash("sha256").update(stored).digest("hex") !== sha256) {
      throw new Error("put: the SHA-256 checksum does not match");
    }
    this.objects.set(key, stored);
  }

  async get(key) {
    await this.#called("get", key);
    const bytes = this.objects.get(key);
    return bytes ? { size: bytes.length, arrayBuffer: async () => bytes.slice().buffer } : null;
  }

  async head(key) {
    await this.#called("head", key);
    const bytes = this.objects.get(key);
    return bytes ? { size: bytes.length } : null;
  }

  async delete(keys) {
    await this.#called("delete", keys);
    for (const key of [keys].flat()) this.objects.delete(key);
  }

  async list({ prefix = "", cursor = "" } = {}) {
    await this.#called("list", prefix);
    const keys = [...this.objects.keys()].filter((key) => key.startsWith(prefix) && key > cursor).sort();
    const page = keys.slice(0, this.pageSize);
    const objects = page.map((key) => ({ key }));
    return keys.length > page.length ? { objects, truncated: true, cursor: page.at(-1) } : { objects, truncated: false };
  }
}

class Storage {
  // The lower of the row limits Cloudflare documents: 8 MB for Durable Objects, 2 MB for D1.
  #db = new DatabaseSync(":memory:", { limits: { length: 2_000_000 } });
  #hasKv = false;
  alarmAt = null;

  sql = {
    exec: (query, ...values) => {
      if (/^\s*(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)\b/i.test(query)) {
        throw new Error("sql.exec() runs no transaction statements");
      }
      if (values.length === 0 && query.includes(";")) {
        this.#db.exec(query);
        return { toArray: () => [] };
      }
      // BLOBs go in and come out as an ArrayBuffer, where Node has a Uint8Array.
      const bound = values.map((value) => {
        if (ArrayBuffer.isView(value)) throw new TypeError("a BLOB is bound as an ArrayBuffer");
        return value instanceof ArrayBuffer ? new Uint8Array(value) : value;
      });
      const rows = this.#db.prepare(query).all(...bound);
      for (const row of rows) {
        for (const name in row) {
          if (row[name] instanceof Uint8Array) row[name] = Uint8Array.from(row[name]).buffer;
        }
      }
      return { toArray: () => rows };
    },
  };

  kv = {
    get: (key) => {
      if (!this.#hasKv) return undefined;
      const row = this.#db.prepare("SELECT value FROM _cf_kv WHERE key = ?").get(key);
      return row && JSON.parse(row.value);
    },
    put: (key, value) => {
      this.#db.exec("CREATE TABLE IF NOT EXISTS _cf_kv (key TEXT PRIMARY KEY, value TEXT)");
      this.#hasKv = true;
      const text = JSON.stringify(value);
      this.#db.prepare("INSERT OR REPLACE INTO _cf_kv VALUES (?, ?)").run(key, text);
    },
  };

  transactionSync(step) {
    const hadKv = this.#hasKv;
    this.#db.exec("BEGIN");
    try {
      const value = step();
      if (value instanceof Promise) throw new Error("transactionSync takes no async step");
      this.#db.exec("COMMIT");
      return value;
    } catch (error) {
      this.#db.exec("ROLLBACK");
      this.#hasKv = hadKv;
      throw error;
    }
  }

  async setAlarm(at) {
    this.alarmAt = at;
  }

  async getAlarm() {
    return this.alarmAt;
  }

  get bytes() {
    const [{ page_count: count }] = this.#db.prepare("PRAGMA page_count").all();
    return count * this.#db.prepare("PRAGMA page_size").get().page_size;
  }

  /** Whether anything at all was ever stored. */
  get isEmpty() {
    return this.#db.prepare("SELECT count(*) AS n FROM sqlite_schema").get().n === 0;
  }

  get rowsChanged() {
    return this.#db.prepare("SELECT total_changes() AS n").get().n;
  }
}

/** A Durable Object namespace: one instance per name at a time, and storage that outlives it. */
export class Namespace {
  storages = new Map();
  #live = new Map();
  requests = 0;

  constructor(Class, env) {
    this.Class = Class;
    this.env = env;
  }

  idFromName(name) {
    return name;
  }

  #instance(name) {
    if (!this.storages.has(name)) this.storages.set(name, new Storage());
    if (!this.#live.has(name)) {
      this.#live.set(name, new this.Class({ storage: this.storages.get(name) }, this.env));
    }
    return this.#live.get(name);
  }

  get(name) {
    return {
      fetch: (request) => {
        this.requests++;
        return this.#instance(name).fetch(request);
      },
    };
  }

  /** Drops the instance and what it held in memory, as an eviction or a restart does. */
  evict(name) {
    this.#live.delete(name);
  }

  /** Runs every alarm that is due, as the platform does. */
  async runAlarms() {
    for (const [name, storage] of this.storages) {
      if (storage.alarmAt === null || storage.alarmAt > Date.now()) continue;
      storage.alarmAt = null;
      await this.#instance(name).alarm();
    }
  }
}

/**
 * The server on these stand-ins, keeping bodies in `store`: `{ fetch, env }`. Only for "r2" is a
 * bucket bound, as in the deployments. `vars` replaces parts of its environment.
 */
export async function localServer(store, vars = {}) {
  const { default: worker, Library } = await import("../src/index.js");
  const env = {
    ...{ FONGO_ENVIRONMENT: "staging-test", LIBRARY_TTL_DAYS: "7", BODY_STORE: store },
    ...(store === "r2" && { BODIES: new Bucket() }),
    ...vars,
  };
  env.LIBRARIES = new Namespace(Library, env);
  return { fetch: (request) => worker.fetch(request, env), env };
}
