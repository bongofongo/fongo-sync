// Serves the test server on a loopback port, for the Rust harness and an application's own tests.
// Everything is in memory and goes when it stops. BODY_STORE ("r2" or "durable-object"),
// STAGING_CREATE_KEY and PORT come from the environment; it prints its address, and on SIGINT or
// SIGTERM what it was asked to do.

import { createServer } from "node:http";
import { localServer } from "./platform.js";

const { BODY_STORE, STAGING_CREATE_KEY, PORT } = process.env;
const { fetch, env } = await localServer(BODY_STORE, { STAGING_CREATE_KEY });

const server = createServer(async (incoming, outgoing) => {
  const { method, headers, url } = incoming;
  const hasBody = method !== "GET" && method !== "HEAD";
  const request = new Request(`http://${headers.host}${url}`, {
    method,
    headers,
    ...(hasBody && { body: incoming, duplex: "half" }),
  });
  const answer = await fetch(request);
  const body = Buffer.from(await answer.arrayBuffer());
  incoming.resume();
  outgoing.writeHead(answer.status, Object.fromEntries(answer.headers));
  outgoing.end(body);
});

// The harness goes silent for several seconds while it seals a file. Node would close the idle
// connection after five, just as the next request is sent on it.
server.keepAliveTimeout = 120_000;
server.listen(Number(PORT ?? 0), "127.0.0.1", () => {
  console.log(`http://127.0.0.1:${server.address().port}`);
});

function stop() {
  const storages = [...env.LIBRARIES.storages.values()];
  const sum = (lengths) => lengths.reduce((total, length) => total + length, 0);
  const usage = {
    objects: storages.length,
    librariesStored: storages.filter((storage) => !storage.isEmpty).length,
    objectRequests: env.LIBRARIES.requests,
    rowsChanged: storages.reduce((sum, storage) => sum + storage.rowsChanged, 0),
    databaseBytes: sum(storages.map((storage) => storage.bytes)),
    ...(env.BODIES && {
      r2: env.BODIES.counts,
      r2Objects: env.BODIES.objects.size,
      r2Bytes: sum([...env.BODIES.objects.values()].map((bytes) => bytes.length)),
    }),
  };
  console.log(JSON.stringify(usage, null, 2));
  process.exit(0);
}
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
