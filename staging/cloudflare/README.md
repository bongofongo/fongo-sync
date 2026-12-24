# The staging test server

A fongo-sync server for Cloudflare that exists to be tested against. **It is not a production
server and must hold synthetic data only.** It deletes every library, files included, seven days
after its creation.

It serves protocol version 1 as [docs/self-hosting.md](../../docs/self-hosting.md) describes it at
commit `acc8853`: everything but notifications. It is plain JavaScript with no dependencies.

**It has never been deployed or run on Cloudflare's runtime.** What has been run is under
[What has been checked](#what-has-been-checked).

| Path | What it is |
|---|---|
| `src/index.js` | the Worker: capabilities, and which library a request is for |
| `src/library.js` | the Durable Object that is one library |
| `src/bodies.js` | the two places bodies are kept: R2, or the Durable Object itself |
| `src/auth.js`, `src/wire.js` | signatures and tokens; paths, limits, JSON and byte layouts |
| `wrangler.r2.jsonc`, `wrangler.do.jsonc` | two deployments, one for each place |
| `local/` | stand-ins for the platform, and the server on a loopback port |
| `test/` | tests that need Node alone |
| `harness/` | the testkit's conformance suite, run against a real address |

## How it works

Each library is one Durable Object, named by the library's id. Its SQLite storage holds everything
whose order or freshness matters: devices, nonces, the log's index, blob records, claims,
retirements and settled positions.

The same code keeps the bodies of envelopes and chunks in one of two places, which `BODY_STORE`
names, and each has a deployment of its own so that both are tested:

- **`r2`**, as docs/self-hosting.md suggests for a real server.
- **`durable-object`**, the library's own SQLite, in rows of at most 1 MiB. A body and the row that
  names it are written in one transaction. It needs no R2.

A library keeps the store it was made with. Every answer to `GET /v1/capabilities` names the store in
`x-fongo-body-store`, and the harness prints it.

With R2 a body is stored there first, under a key never used before, and only then does one transaction give
it a number. That transaction checks again whatever may have changed meanwhile. A stop between the
two leaves an object that nothing names, never a number without its envelope.

## Isolation and access

- **Its own resources.** Each deployment is a Worker and a Durable Object namespace of its own,
  `fongo-sync-staging-test-r2` or `-do`, and the first has a bucket. Neither is bound to anything
  else. The configurations name no account, zone, route or custom domain, and turn preview addresses
  and stored logs off.
- **Its own account.** This one the owner has to see to. Cloudflare's usage and spending limits count
  per account, so a test that runs away in an account shared with production can stop production.
- **Creating a library takes a token.** The server wants an HMAC-SHA256 made with
  `STAGING_CREATE_KEY` over a label, the library's id and an expiry at most 24 hours ahead. It comes
  in the protocol's own `entitlement` field, so the client needs no change. With no valid key set,
  nobody can create anything.
- **Everything else takes a listed device's signature**, as in the protocol. A nonce works once.
- **A request without either stores nothing**, but it does reach the Worker and can start a Durable
  Object. [What it costs](#what-it-costs) says what to do about that.
- **It says what it is.** Every answer carries `x-fongo-environment: staging-test`, and the harness
  refuses to run against a server that does not say so. The Worker answers only `internal` unless
  `FONGO_ENVIRONMENT` is exactly `staging-test`.
- **Everything expires.** `LIBRARY_TTL_DAYS` (1 to 30) after its creation a library's rows and
  objects are deleted. Its id stays taken, and all its routes answer `library_deleted`, from that
  moment on, even where the deletion itself is late. An alarm does the deleting. If Cloudflare drops
  the alarm, which it does with one that a spending limit has held for seven days, the next request
  for the library sets it again; one nobody asks after keeps its rows until the Worker is deleted.

Cloudflare Access cannot stand in front of it: `HttpTransport` has no way to send Access's headers.

## Testing locally

This needs Node 24 or later, and nothing installed:

```bash
npm test
```

To run the conformance suite, start the server in one terminal, with `BODY_STORE` as `durable-object`
and then again as `r2`. The key is a throwaway for this
computer; never use it for a deployment.

```bash
BODY_STORE=durable-object PORT=8787 STAGING_CREATE_KEY=0707070707070707070707070707070707070707070707070707070707070707 npm run serve
```

Then, in another terminal, from `harness/`:

```bash
FONGO_STAGING_URL=http://127.0.0.1:8787 FONGO_STAGING_CREATE_KEY=0707070707070707070707070707070707070707070707070707070707070707 cargo run --locked
```

## Deploying

Do this once for each deployment, the one without R2 first: it costs least and shows most of what is
unproven. The commands name `wrangler.do.jsonc`; for the other write `wrangler.r2.jsonc`. There is no
`wrangler.jsonc`, so that a command that names neither does nothing.

Every step here is the owner's to take; nothing in this directory does any of it by itself. Read
[What it costs](#what-it-costs) first. Run the steps from this directory.

What it takes:

- a Cloudflare account with nothing else in it, with a `workers.dev` subdomain; and
  for the R2 deployment an R2 subscription, bought through a checkout even to use its free tier;
- a login or API token that may edit Workers scripts and R2 storage in that account, and no other.
  Set `CLOUDFLARE_ACCOUNT_ID` to that account's id in the shell used for every command below: the
  configuration names no account, and a login may reach several;
- Wrangler. These steps were written from the documentation of 4.177.0, which was not run.

1. Log in, and check that the account shown is the staging one:

   ```bash
   npx wrangler@4.177.0 login
   ```

   ```bash
   npx wrangler@4.177.0 whoami
   ```

2. Make the key that opens the server. `.dev.vars` is ignored by git; keep the file private.

   ```bash
   (umask 077 && printf 'STAGING_CREATE_KEY="%s"\n' "$(openssl rand -hex 32)" > .dev.vars)
   ```

3. Try it on Cloudflare's own runtime, on this computer. This is the first time the code meets that
   runtime, so do not skip it. Then run the harness against `http://127.0.0.1:8787`, as in step 6.

   ```bash
   npx wrangler@4.177.0 dev --config wrangler.do.jsonc --port 8787
   ```

4. For the R2 deployment only, make the bucket, with a rule that clears whatever the server itself missed. The rule's age has to
   be more than `LIBRARY_TTL_DAYS`, or it would delete files of libraries still in use.

   ```bash
   npx wrangler@4.177.0 r2 bucket create fongo-sync-staging-test-bodies
   ```

   ```bash
   npx wrangler@4.177.0 r2 bucket lifecycle add fongo-sync-staging-test-bodies expire --expire-days 31
   ```

5. See what would be uploaded, and then deploy it with its key:

   ```bash
   npx wrangler@4.177.0 deploy --config wrangler.do.jsonc --dry-run
   ```

   ```bash
   npx wrangler@4.177.0 deploy --config wrangler.do.jsonc --secrets-file .dev.vars
   ```

6. Run the conformance suite against the address the deploy printed, from `harness/`:

   ```bash
   FONGO_STAGING_URL=https://fongo-sync-staging-test-do.<subdomain>.workers.dev FONGO_STAGING_CREATE_KEY="$(sed -n 's/^STAGING_CREATE_KEY="\(.*\)"$/\1/p' ../.dev.vars)" cargo run --locked
   ```

It has passed when the harness exits with 0 and the first line of the report says `0 failed`. The
skipped checks are listed with the reason for each; there should be 15.

To point an application's test build at the server, get a token for the library it is about to
create, good for an hour, and pass it as the entitlement:

```bash
FONGO_STAGING_CREATE_KEY=<key> cargo run --locked -- token <library id>
```

**To shut it out**, replace the key, which stops new libraries, or delete the Worker, which stops
everything:

```bash
npx wrangler@4.177.0 delete --config wrangler.do.jsonc
```

Cloudflare says that this deletes the Worker "and all associated Cloudflare developer platform
resources", and does not spell out the Durable Objects' storage, so look in the dashboard that the
namespace is gone. The bucket is separate: empty it in the dashboard, and then delete it with
`r2 bucket delete`.

## What it costs

**There is no reliable spending cap for the R2 deployment.** Decide what to do about that before
deploying; everything here is from Cloudflare's documentation as read on 24 December 2026.

One run of the suite, counted on the local stand-ins, makes about 500 requests, 71 R2 writes and 532
R2 reads, changes about 660 rows (Cloudflare counts index entries on top) and leaves 16 MB for seven
days. Without R2 it changes about 740 rows and the 16 MB are in the Durable Objects. That is far inside every free allowance. The risk is not the tests but strangers, mistakes and
a leaked key.

What bounds what:

| Control | What it does | What it does not do |
|---|---|---|
| Workers Free | past 100,000 requests a day, requests fail (error 1027) until midnight UTC. Past 100,000 rows written or 13,000 GB-s of Durable Object time a day, objects fail too | bound R2, which is a subscription of its own; its free tier is an allowance, and use past it is billed |
| Spending limit | on a paid plan, stops Workers or Durable Objects, each on its own, and so slows R2's use through them | cover R2 or stored data, or promise a highest invoice: Cloudflare says reporting lags. One on Durable Objects also holds the alarms that delete old libraries |
| Budget alert | sends an email | stop anything |

**Workers Free bounds R2 only by accident.** The bucket is private and this server alone reaches it,
so its daily requests limit how often it is used. *Derived*, not promised by Cloudflare: 100,000
requests a day for a month, each one a write, come to about $14; each one a full page of the log, to
about $32; and filling the bucket without pause, to some $54 a month of storage, or $230 with
`LIBRARY_TTL_DAYS` at 30. Writes and storage add up. The limit on rows written should stop all of
these several times sooner. Each takes the create key or a listed device's key. It holds only while
the account stays on Workers Free, the bucket stays private and nothing else uses R2. On a paid plan
only a Workers spending limit slows it, late and roughly, and not what is already stored.

**Someone with no key cannot make the server store anything of theirs, or use R2**; tests hold the
server to that. The one exception is housekeeping: a request that names a library whose time is up
and whose alarm was lost sets the alarm again, once, and the library's objects are then deleted. They can still use up the day's requests, which on Workers Free stops every Worker in the
account until midnight UTC and costs nothing, and on a paid plan is billed without end.

**Someone who also knows the ids of a library and a listed or removed device can keep its object
running**, by sending bodies slowly under a signature that is false. Durable Objects are billed for
the time a request is open. One object kept busy all day is about 11,000 of Workers Free's 13,000
GB-s, so two would use up the day; on a paid plan it is about $4 a month each past what is included.
The server gives a chunk or an envelope two minutes to arrive and any other body ten seconds, and
bounds the memory one library gives to bodies not yet verified: 32 MiB of chunks, 16 MiB of
envelopes and 8 MiB of the rest, past which it answers `rate_limited`. Someone who keeps sending can
use up a share and have the library's own requests of that kind refused meanwhile. The shares are
apart so that holding chunks and envelopes open does not stop a device from being removed; to stop
that takes well over a hundred requests every ten seconds. Those ids are not
secret, but they are only seen by the library's own devices and by whoever can read their traffic.

Controls against strangers, the most useful first:

1. **An account with nothing else in it, on Workers Free.** The harm is then an outage of the test.
2. **Exposure only while testing.** Set `workers_dev` to `false` and deploy again, or delete the
   Worker, when a test is over.
3. **A custom domain with a WAF rule that lets in only the testers' addresses.** The free plan has
   five such rules, and one rate limiting rule besides, and the client needs no change. It takes a domain in the account and testers
   whose addresses do not change; then turn `workers_dev` off, or it stays open beside it.
4. **Cloudflare Access**, which is checked before the Worker runs, but which today's `HttpTransport`
   cannot pass. The harness, or an application, would need a transport that adds Access's headers.
5. **The Workers rate limiting binding.** It counts approximately, per location, and only after the
   Worker has started, so it spares Durable Objects and not Worker requests. It is not used here.
6. **On a paid plan**, spending limits on both Workers and Durable Objects, a budget alert, and
   `limits.cpu_ms` in the configuration. None of them is a cap, as above.

### The two stores compared

- **Cost.** `durable-object` needs no R2 subscription, and on Workers Free going over a limit makes
  requests fail rather than cost money. That is the nearest thing to a cap there is.
- **Sizes.** The largest body is a chunk of 4,194,344 bytes; an envelope is at most 1,048,576 here.
  Cloudflare documents 8 MB for a string, BLOB or row in a Durable Object, and 2 MB in D1. Rows of
  1 MiB fit both, at five rows a full chunk. The local tests hold SQLite to 2,000,000 bytes.
- **What only `r2` tests.** A body stored before its number, objects left over by a stop between the
  two, and R2 slow, failing or missing an object.
- **What only `durable-object` tests.** Large BLOBs, transactions that hold them, and the limits on a
  Durable Object's storage: 5 GB in the whole account on Workers Free, some 300 runs of the suite
  within seven days, and 100,000 rows written a day.
- **The same risk in both.** Workers Free documents 10 ms of CPU a request, and does not say clearly
  whether a Durable Object gets that or its own 30 seconds. Hashing a full chunk took 32 ms on a 2011
  laptop without SHA instructions. Only a run on Cloudflare can tell.

## What has been checked

On a computer with Node 26 and no Cloudflare software, on 24 December 2026:

- `npm test`: 77 tests, all passing, most of them once for each store. They cover the pinned byte layouts and what the suite cannot see
  from outside: the clock, stops between two writes, races, full logs and allowances, expiry, and
  requests without a token. Before the second store was added they found
  every one of 34 faults put into the server on purpose; that has not been repeated since.
- The conformance suite of `acc8853`, through the real client and `HttpTransport` over plain HTTP on
  loopback: 73 passed, 0 failed, 15 skipped, with each store.

A reviewer that had not written the server, another instance of the same kind of AI model, then read
it against the contract and Cloudflare's documentation and tried to break it. It found a way to
replay an old request, a library that could outlive its time, and unbounded memory for unverified
bodies. These were fixed, each with a test that failed before. The same reviewer then tried to get round the
fixes, and found that the bound on memory let a stranger keep a device from being removed. That is
fixed too. That last change, and all of the second store, have had no independent review. None of this is a substitute for a review by a
person.

`local/platform.js` stands in for the platform. It follows the documentation, and so shares any
misreading of it. **Nothing here has met workerd, R2, TLS or Cloudflare's network.** In particular
unproven are input and output gates, alarms and their retries, memory, CPU and daily limits, what
is left behind when a client disconnects during a write to R2, how a refusal reaches a client
that is still sending its body, and whether `workers.dev`'s Browser Integrity Check, which cannot be
turned off, lets the client's `fongo-sync/0.1.0` user agent through.

## Limits

- No notifications. The capabilities say so; the client opens no such channel, and the suite cannot
  test one.
- It deletes no file before its library ends. It records claims, retirements and settled positions,
  and states no `blob_wait_days`.
- No limit on how often it is asked, and no bound on how many blob records a library has.
- A full chunk has to arrive within two minutes, which takes about 280 kbit/s. The client itself would
  wait five. One that takes longer is `rate_limited`, and so is every try after it. The contract has
  that code for how often requests are made, so this stretches it.
- The nonce of a refused create is kept in memory alone unless the library lists the key, so that a
  stranger can make the server store nothing. If the object is evicted in between, a repeat is
  judged afresh instead of answered `replayed_request`. This and the time a body may take are
  the known departures from the contract.
- Where the contract is unclear, it does as `TestServer` does (U1, U2, U6, U7, U9). It refuses a body
  that is too long after finding the device and before checking the signature (U3), and an append to
  a full log with `library_full` (U4).
- It refuses keys that are no point of the curve, or of small order, as `malformed_request`.
- The 15 skipped checks are those the suite always leaves out: what the contract leaves unclear, and
  what cannot be seen from outside.
- The contract is pinned. When protocol, testkit or self-hosting.md change, run both sets of tests
  again before trusting this server.
