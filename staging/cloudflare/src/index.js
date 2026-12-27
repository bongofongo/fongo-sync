// The staging test server for fongo-sync: test-only, for synthetic data. This Worker serves the
// capabilities and hands every request about a library to that library's Durable Object.

import { storeFor } from "./bodies.js";
import { Claim, ISOLATE } from "./memory.js";
import {
  ENVIRONMENT,
  LIMITS,
  PATIENCE,
  answerTo,
  discard,
  hexField,
  json,
  longestBody,
  parseJson,
  parseTarget,
  readBody,
  refuse,
  targetOf,
} from "./wire.js";

export { Library } from "./library.js";

async function serve(request, env) {
  // A deployment that was not made from this directory's configuration serves nothing.
  if (env.FONGO_ENVIRONMENT !== ENVIRONMENT) throw new Error("FONGO_ENVIRONMENT is not staging-test");
  const store = storeFor(env);
  const route = parseTarget(targetOf(request.url)) ?? refuse("not_found");
  const object = (library) => env.LIBRARIES.get(env.LIBRARIES.idFromName(library));
  if (route.library) return object(route.library).fetch(request);

  const longest = longestBody(route, request.method);
  if (route.name === "capabilities") {
    const answer = json(200, LIMITS);
    answer.headers.set("date", new Date().toUTCString());
    // For whoever tests both deployments to see which one this is.
    answer.headers.set("x-fongo-body-store", store);
    return answer;
  }
  // Only its body says which library a create is for.
  const claim = new Claim(ISOLATE.create);
  try {
    const body = await readBody(request, longest, PATIENCE.create, claim);
    const library = hexField(parseJson(body).library, 16);
    const { url, method, headers } = request;
    return await object(library).fetch(new Request(url, { method, headers, body }));
  } finally {
    claim.release();
  }
}

export default {
  async fetch(request, env) {
    try {
      return await serve(request, env);
    } catch (error) {
      await discard(request);
      return answerTo(error);
    }
  },
};
