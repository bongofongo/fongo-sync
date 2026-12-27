#!/usr/bin/env node
// Shows, or loses, what one library has in the R2 bucket of a test server, which is something the
// server itself offers no way to do. The harness's `lost` runs it.
//
//   bucket.js list <prefix>   prints each key that begins so, and its size
//   bucket.js lose <prefix>   deletes those objects and prints their keys
//
// A prefix begins with a library's id, so that it cannot reach another's objects by mistake.
// FONGO_BUCKET names the bucket. With CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID it is the
// one on Cloudflare; with FONGO_LOCAL_STATE, the directory given to `wrangler dev --persist-to`,
// it is the one there.

import { execFileSync } from "node:child_process";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

const { FONGO_BUCKET, FONGO_LOCAL_STATE, CLOUDFLARE_API_TOKEN, CLOUDFLARE_ACCOUNT_ID } = process.env;
const [action, prefix] = process.argv.slice(2);
const isUsable = ["list", "lose"].includes(action) && /^[0-9a-f]{32}\/[a-z0-9/-]*$/.test(prefix ?? "");
if (!isUsable || !FONGO_BUCKET || !(FONGO_LOCAL_STATE || (CLOUDFLARE_API_TOKEN && CLOUDFLARE_ACCOUNT_ID))) {
  console.error("usage: bucket.js list|lose <library id>/[log|blobs]; see its first lines for the environment");
  process.exit(2);
}

/** Wrangler's own store for local R2 keeps each bucket's index in a database of its own. */
const local = {
  objects() {
    const dir = join(FONGO_LOCAL_STATE, "v3/r2/miniflare-R2BucketObject");
    return readdirSync(dir)
      .filter((name) => name.endsWith(".sqlite") && name !== "metadata.sqlite")
      .flatMap((name) => {
        const db = new DatabaseSync(join(dir, name), { readOnly: true });
        const query = "SELECT key, size FROM _mf_objects WHERE substr(key, 1, ?) = ? ORDER BY key";
        const rows = db.prepare(query).all(prefix.length, prefix);
        db.close();
        return rows;
      });
  },
  lose(key) {
    const args = ["--yes", "wrangler@4.177.0", "r2", "object", "delete", `${FONGO_BUCKET}/${key}`];
    const options = { stdio: ["ignore", "ignore", "inherit"], env: { ...process.env, WRANGLER_SEND_METRICS: "false" } };
    execFileSync("npx", [...args, "--local", "--persist-to", FONGO_LOCAL_STATE], options);
  },
};

const cloudflare = {
  async ask(path, method = "GET") {
    const url = `https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}/r2/buckets/${FONGO_BUCKET}/objects${path}`;
    const answer = await fetch(url, { method, headers: { authorization: `Bearer ${CLOUDFLARE_API_TOKEN}` } });
    const body = await answer.json().catch(() => ({}));
    if (answer.ok && body.success) return body;
    const errors = (body.errors ?? []).map(({ code, message }) => `${code} ${message}`).join("; ");
    throw new Error(`Cloudflare answered ${answer.status} to ${method}: ${errors}`);
  },
  async objects() {
    const found = [];
    let cursor;
    do {
      const query = new URLSearchParams({ prefix, per_page: "1000", ...(cursor && { cursor }) });
      const { result, result_info: info } = await this.ask(`?${query}`);
      found.push(...result);
      cursor = info?.is_truncated ? info.cursor : undefined;
    } while (cursor);
    return found.filter(({ key }) => key.startsWith(prefix));
  },
  lose(key) {
    return this.ask(`/${encodeURIComponent(key)}`, "DELETE");
  },
};

try {
  const bucket = FONGO_LOCAL_STATE ? local : cloudflare;
  for (const { key, size } of await bucket.objects()) {
    if (action === "lose") await bucket.lose(key);
    console.log(key, size);
  }
} catch (error) {
  console.error(error.message);
  process.exit(1);
}
