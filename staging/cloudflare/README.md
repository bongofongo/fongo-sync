# The staging test server

A fongo-sync server for Cloudflare that exists to be tested against. **It is not a production
server and must hold synthetic data only.** It deletes every library, files included, seven days
after its creation.

It serves protocol version 1 as [docs/self-hosting.md](../../docs/self-hosting.md) describes it at
commit `8e4d52f`: everything but notifications. That includes the conditional read, `read_have`: a
device names the hash of the envelope at its cursor, and where the server stores that one it sends only
what follows. It is plain JavaScript with no dependencies.

**The server is that of `f4f0cbf`, deployed again on 31 December 2026 with each store. Devices with the
client of `8e4d52f` synced through both deployments, and both passed the conformance suite of that commit, the
one with R2 at its second run: in the first one append was answered `internal`, for a reason not found.
Later that day both passed the suite again, and four scenarios, with the client of `40d9401`.**
What the contract has come to say between `fa12c8e` and `8e4d52f` binds devices, not servers: when a device may
forget a claim, and what is claimed after a rebuild. [What has been checked](#what-has-been-checked) says what that leaves open.

| Path | What it is |
|---|---|
| `src/index.js` | the Worker: capabilities, and which library a request is for |
| `src/library.js` | the Durable Object that is one library |
| `src/bodies.js` | the two places bodies are kept: R2, or the Durable Object itself |
| `src/memory.js` | how much memory unverified bodies may hold, and which gives way |
| `src/auth.js`, `src/wire.js` | signatures and tokens; paths, limits, JSON and byte layouts |
| `wrangler.r2.jsonc`, `wrangler.do.jsonc` | two deployments, one for each place |
| `local/` | stand-ins for the platform, and the server on a loopback port; what reaches into a bucket, and what sets a process's clock ahead |
| `test/` | tests that need Node alone |
| `harness/` | the testkit's conformance suite, and devices that sync with each other, run against a real address |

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

The log's index keeps the SHA-256 of each envelope, worked out from its bytes when it was appended. An
append sent again is known by it, and a conditional read is compared with it. So one that matches reads
no body for the comparison, and with R2 a sync with nothing to do touches no object. An append sent
again does ask the store whether the body is still there, with R2 by a `head`, and has it stored again
where it is not; [below](#what-the-other-scenarios-showed), "A lost object".

**The body of a request refused before it was read is read and dropped first**: at most 8 MiB, for
two seconds, or a quarter of one while nothing comes. On workerd, an object that answers while the
Worker still passes a body on breaks that off with an uncaught "Can't read from request stream after
response has been sent". Behind the development proxy of `wrangler dev` the sender of a few megabytes
often got a reset connection and no answer besides. Cloudflare's own edge delivered such an answer
without this. A body that is refused part way, for passing a limit its stated length did not or for
coming too slowly, is cancelled, and behind that proxy its sender may still see a reset.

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
  Object. [What it costs](#what-it-costs) says what to do about that. A removed device still has a
  key: each request it signs is refused and still leaves a row with its nonce, for a little over an
  hour, since the contract has the nonce used up before the removal is looked at.
- **It says what it is.** Every answer carries `x-fongo-environment: staging-test`, and the harness
  refuses to run against a server that does not say so. The Worker answers only `internal` unless
  `FONGO_ENVIRONMENT` is exactly `staging-test`.
- **Everything expires.** `LIBRARY_TTL_DAYS` (1 to 30) after its creation a library's rows and
  objects are deleted. Its id stays taken, and all its routes answer `library_deleted`, from that
  moment on, even where the deletion itself is late. An alarm does the deleting. If Cloudflare drops
  the alarm, which it does with one that a spending limit has held for seven days, the next request
  for the library sets it again, a create that names its id included; one nobody asks after keeps
  its rows until the Worker is deleted.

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

### Devices that sync with each other

The suite sends single requests. `sync` runs whole devices instead, each with a database, a file
store and a connection of its own, through `fongo-sync-app` as an application would. It takes the
same two variables, here and against a deployment:

```bash
FONGO_STAGING_URL=http://127.0.0.1:8787 FONGO_STAGING_CREATE_KEY=0707070707070707070707070707070707070707070707070707070707070707 cargo run --locked -- sync
```

Device A creates a library and sends 200 rows; B joins; both edit the same rows at once; a file of
two chunks goes from A to B; B deletes rows; both sync with nothing to do; C joins late; A removes C.
After each phase it compares what the devices hold and prints the requests by route, with their
statuses, the bytes of their bodies (headers are not counted) and the time spent waiting for them.
At the end it prints one table, as [below](#what-has-been-checked). It stops at the first thing that
is not as it should be, prints the last twelve exchanges, with the answer's headers and body where it
was a refusal, and exits with 1. The content is the same in every run, so the counts of two runs can
be compared; the databases are in a temporary directory that is removed. Each run leaves one library
of some 6.4 MB on the server until it expires.

### Pages, broken transfers, many writers, the scheduler

These are run as `sync` is, with the word in its place, here and against a deployment, and report and
fail as it does:

| Command | What it does | Requests | Takes |
|---|---|---:|---:|
| `pages` | A sends 99 envelopes while B is away; B comes back and C joins, 32 envelopes to a page; then six envelopes of 0.9 MB, of which 4 MiB make a page | 374 | 1 min |
| `cut` | a file of four chunks, whose upload is broken off five times and its download four, each time at another point | 48 | 1½ min |
| `writers` | five devices edit the same rows and sync, all at once, for three minutes | 1,500 to 1,900 | 3 min |
| `scheduled` | the scheduler of `fongo-sync-app` decides when three devices sync, while edits arrive for two minutes, until they agree, and for a minute after | 185 | 4½ min |
| `soak [<minutes> [<devices> [<seed>]]]` | devices, 4 for 30 minutes unless told otherwise, that edit at random, files too, with some syncs broken off; then all of them have to agree, [below](#a-soak) | 6,200 | 31 min |
| `lost <program>` | R2 loses an envelope between two others, which is then sent again by hand, and a file's chunk; needs `r2` and a way to delete objects, [below](#an-object-that-r2-lost) | 68 | 13 s |
| `late` | A sends the row that names a file and uploads the file 5 or 40 seconds later, three times each; B asks for it at once, and again when its client is due to; once more, asking only as the reports suggest. Then what asking too early costs | 143 | 6 min |
| `refuse` | a leave and a remake that would lose edits, uploads, files or envelopes not read are refused with their counts; once a sync and the transfers left nothing to lose they are done, [below](#what-would-be-lost-and-a-device-rebuilt) | 138 | 15 s |
| `rebuild` | a device is rebuilt from the server while an append of its own is held up; it claims the files its envelopes name, and every file a row names is fetched by a third device, [below](#what-would-be-lost-and-a-device-rebuilt) | 98 | 14 s |
| `expiry` | creates with tokens that have run out, run out meanwhile, or are good for too long | 28 | 20 s |
| `ended <library id>` | asks whether a library's time is up; exits with 0 if it is and 1 if not | 3 | |

`cut` sends everything through a relay it opens on this computer, which counts the bytes on the wire
and breaks the connection after as many as it is told to. For `https://` the relay is a proxy, so
TLS stays between client and server. The tables count a request that was cut with its whole body;
the line of each phase says what really passed.

### What would be lost, and a device rebuilt

`refuse`: A has two rows not sent, a file whose upload waits, and has not read an envelope of B's that
names another file. `Library::leave` has to count 2 rows, 1 file and 1 envelope, and `Library::remake`
the envelope alone, since a move takes along what was not sent. Then nothing may have changed: A's rows,
credentials and queued upload, and the library's log, storage and devices on the server, where the
refused calls may have asked for nothing but reads and one query. After a sync the files are left to
lose; after an upload and a download the plain `leave` is done. B's `remake` is refused in the same way until it
has read and fetched all; then it moves with a row not sent and an upload waiting, and C, which joins the new library,
has to get every row and every file. The server's tokens are for one library's id, and `remake` tells
that to nobody beforehand, so the harness stores the credentials the move is to use itself
(`CredentialStore::store_next`), which `remake` takes up.

`rebuild`: A sends files, and then an envelope that names a file of B's too. The harness refuses its claims with
`library_full` and holds the plain append up, so the server gets neither. A is rebuilt as
`fongo_sync_client::resend_all` tells an application it can (uninstall, delete the rows, install), and its next
sync has to claim every file its envelopes name before it settles. B lets its file go and retires it,
and both settle past that. Only then does the harness let the held append through: A has to claim
the file again as it reads it. In the end C joins and has to get each file a row names, byte for byte.
**This server deletes no file before its library ends**, so a claim that was not made would show in
the counts of claims that the scenario checks, never as a lost file.

### A soak

`soak` prints its seed. The same seed gives each device the same choices, but not the same run, since
what a device finds to edit depends on what has reached it. Every 2 to 12 seconds a device makes up to
three edits and syncs: it adds, changes, moves and deletes notes, half of them among the first four by
title, so that devices meet in the same rows; it adds, renames and deletes folders that notes elsewhere
may just have been moved to; and it sets, replaces and clears files of 2 to 200 KB. Of the syncs 12 in 100
are dropped at a random moment, and 8 in 100 lose the answer to their append. A sync that ends well is
followed by the transfers that are due.

Then the devices sync until a pass over them moves nothing and only reads, within eight passes, and one
more device joins. It fails unless all of them hold the same rows, every file these name with its hash,
no row waiting for another and no transfer due for those files; and at any sync that reports an envelope
refused, blocked or from a newer version, a row that cannot be sent, a node that two databases share, or a
stop. It then names the rows that differ. It lists each row held back, and each time a device was told that a
deletion took work (a conflict over `$deleted`), with the edit and the deletion that met. For that it keeps
what each edit wrote and what each deleted row held: the pair has to be an edit on one device made after the
one whose value the row still showed on the device that deleted it. A report without such a pair is printed as
`NOT EXPLAINED`, with all that was done to its row, and does not fail the run. With `FONGO_SOAK_KEEP` set to a directory it copies the
databases of a failed run there; the server keeps the library until it expires.

The pace is set by the free plan: four devices make some 200 requests a minute, 6,000 in half an hour.
They stop editing early at 6,800, so that a run with its end stays under 8,000.

## Testing on Cloudflare's runtime locally

`wrangler dev --local` runs the server on workerd, the runtime Cloudflare uses, with its own stand-ins
for storage, and needs no account and no login. `npx` downloads Wrangler. It reads the create key
from `.dev.vars`, which git ignores; this one is the throwaway from above.

```bash
echo 'STAGING_CREATE_KEY=0707070707070707070707070707070707070707070707070707070707070707' > .dev.vars
```

```bash
WRANGLER_SEND_METRICS=false npx --yes wrangler@4.177.0 dev -c wrangler.do.jsonc --port 8787 --ip 127.0.0.1 --local
```

For the other store, name `wrangler.r2.jsonc` and another port, such as 8788. Then run the suite as
above, against that port. What it stored stays in `.wrangler/`, which git ignores too.

Make a new key before deploying: step 2 below replaces this one.

### An object that R2 lost

The server offers no way to lose a body, so `local/bucket.js` deletes it behind the server's back. It
reaches the bucket of `wrangler dev --local` when that was started with `--persist-to`, and only
objects under one library's id, which the harness gives it. From `harness/`:

```bash
FONGO_BUCKET=fongo-sync-staging-test-bodies FONGO_LOCAL_STATE=<the directory> FONGO_STAGING_URL=http://127.0.0.1:8788 FONGO_STAGING_CREATE_KEY=0707070707070707070707070707070707070707070707070707070707070707 cargo run --locked -- lost ../local/bucket.js
```

Against a deployment give it `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` instead of
`FONGO_LOCAL_STATE`, and the name of the deployment's bucket. The token has to be one that may edit
R2. `local/bucket.js list <library id>/` shows what the bucket holds of a library.

### The end of a library

A library lives a day at least, so its end is seen by moving the clock. Start `wrangler dev --local`
with `--persist-to`, make libraries with any of the commands above, and stop it. Then start it again
eight days ahead:

```bash
cc -shared -fPIC -o /tmp/ahead.so local/ahead.c
```

```bash
LD_PRELOAD=/tmp/ahead.so AHEAD_SECS=691200 WRANGLER_SEND_METRICS=false npx --yes wrangler@4.177.0 dev -c wrangler.r2.jsonc --port 8788 --ip 127.0.0.1 --local --persist-to <the directory>
```

Before anything is asked of it, `local/bucket.js list <library id>/` has to show nothing; that is the
alarm's doing alone. Then `ended <library id>` has to say `library_deleted`.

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
- Wrangler. These steps were written from the documentation of 4.177.0, which has since deployed both
  configurations.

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

3. Try it on Cloudflare's own runtime, on this computer, with the new key. Then run the harness
   against `http://127.0.0.1:8787`, as in step 6.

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

The harness stamps its requests with the server's time, which it reads once at the start from the
`Date` header of the capabilities. It prints how far this computer's clock is off, and warns past five
seconds. A server that sends no `Date` leaves it this computer's clock. A token made with `token`
goes by that clock too, so with a clock an hour slow it has expired when it is made.

It has passed when the harness exits with 0 and the first line of the report says `0 failed`. The
skipped checks are listed with the reason for each; there should be 16. Then run it again with
`-- sync` at the end of the command, which has passed when it exits with 0.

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

One run of the suite, counted on the local stand-ins, makes about 590 requests, 74 R2 writes and 970
R2 reads, changes about 760 rows (Cloudflare counts index entries on top) and leaves 16 MB for seven
days. Without R2 it changes about 840 rows and the 16 MB are in the Durable Objects. One run of `sync`
makes 78 requests (86 with the client before `84df51f`), 7 R2 writes and 14 R2 reads (29 before the
conditional read), changes about 100 rows
and leaves 6.4 MB. That is far inside every free allowance. The risk is not the tests but strangers,
mistakes and a leaked key.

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
The server gives a chunk two minutes to arrive, an envelope 30 seconds and any other body ten, and
cancels one that is late. Without those ids a request holds an object for the two seconds in which
the rest of a refused body is read, at most.

**They can also disturb the library's own requests, at a price.** The memory that bodies not yet
verified may hold is bounded, by kind:

| Kind | One library | The isolate |
|---|---|---|
| chunks | 34 MiB | 40 MiB |
| envelopes | 12 MiB | 18 MiB |
| lists of blob ids, and entitlements | 2 MiB | 4 MiB |
| other messages, of at most 1 KiB each | 1 MiB | 2 MiB |
| creates | | 4 MiB |

Where a share is full, the oldest body still arriving gives way to the newest and is answered
`rate_limited`. So bodies held open keep nobody out: a short envelope and the removal of a device,
which arrive in one piece, got through 200 forged envelopes of 516 KiB and 1,500 forged messages held
open at once. What is left is to cut a body off while it arrives, which takes a share's worth of
newer bodies in that time. Measured on the stand-ins, that is eight full chunks within the 3.4
seconds that a chunk takes at 10 Mbit/s, or some 140 requests a minute at 80 Mbit/s for as long as it
is to last; and twelve envelopes of 1 MiB within the 0.84 seconds that one such takes. A sender so
slow that a chunk takes the whole two minutes is still cut off by eight in two minutes. Before this,
seven bodies kept every chunk out for two minutes, and sixteen every envelope. Those ids are not
secret, but they are only seen by the library's own devices and by whoever can read their traffic.

Creates are read before anything is known of them, so anyone can disturb those, at the price of 4 MiB
of newer ones while a create arrives.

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

### What a device costs per day

An estimate for Workers Free, from what was measured on 28 December 2026 with the client of `8e85c56`.
Requests are those of the runs on Cloudflare. Rows written were counted by workerd on this computer, index
entries included, in a copy of the server that logged them, and one is added for each signed request,
since its nonce is deleted later and Cloudflare counts deletions too. That addition is *derived*. Without
it the count here was 2.33 rows a request to the object with `durable-object` and 1.91 with `r2`, and
Cloudflare's own count that day 2.43 and 1.90.

| | Requests | Rows written, `durable-object` | Rows written, `r2` |
|---|---:|---:|---:|
| a sync with nothing to do, or that receives where the library has no file | 2 | 2 | 2 |
| a sync that sends, the library without files | 3 | 9 | 7 |
| a sync that receives, in a library with files | 3.65 | 6 | 6 |
| a sync that sends, in a library with files | 4.8 | 15 | 13 |
| a file of up to 1 MiB sent | 2.8 | 9, and 2 more for each further MiB | 7 |
| a file of up to 4 MiB received | 2.2 | 4 | 4 |

The figures with files are the means of the soak, whose devices replace and delete files all the time,
so they are on the high side.

| A device | Requests a day | Rows written a day, `durable-object` | `r2` | Devices that fit, by requests | by rows, `durable-object` | by rows, `r2` |
|---|---:|---:|---:|---:|---:|---:|
| light, open 8 hours | 79 | 117 | 107 | 1,260 | 850 | 930 |
| light, open all day | 207 | 261 | 251 | 480 | 380 | 390 |
| typical | 310 | 690 | 640 | 320 | 140 | 150 |
| heavy | 1,000 | 2,560 | 2,130 | 100 | 39 | 46 |

What is assumed:

- All: one application, its scheduler's default policy: a sync 30 s after the last edit of a burst, and one
  every 15 minutes while the application is open. Nothing else uses the account.
- Light: 20 edits in five bursts, in a library without files.
- Typical: open 12 hours; 100 edits in 20 bursts, five files of up to 1 MiB sent and ten received, and
  every 15 minutes something from the library's two other devices.
- Heavy: open all day; 60 bursts, 50 photos of 3 MB sent and 100 received, and always something to receive.

**The rows written run out first, not the requests**, at 100,000 a day each: every signed request, a read
as well, writes a row for its nonce and deletes it later. **Storage runs out before either with files**: the
5 GB that Workers Free gives all Durable Objects hold the photos of 33 heavy days of one device, and R2's
free 10 GB those of 66.

R2's free million writes (Class A) a month are enough for 300 heavy devices, which make 3,300 each, one for
each envelope and chunk; the ten million reads (Class B) for 1,190, at 8,400 each. Deleting is free. Neither
is reached before the rows are. The 5 million rows read a day and the 13,000 GB-s are not either: today's
runs read some 15 rows and took 0.003 GB-s a request with `durable-object`, and 12 rows and 0.012 GB-s
with `r2`, by Cloudflare's own count. The limits are those of Cloudflare's pages on Durable Objects pricing and
limits, R2 pricing and Workers limits, as read on 28 December 2026.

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

On a computer with Node 26, on 24 to 28 December 2026:

- `npm test`: 162 tests, 164 since 31 December, all passing, most of them once for each store. They cover the pinned byte
  layouts and what the suite cannot see from outside: the clock, stops between two writes, races,
  full logs and allowances, expiry, bodies that arrive slowly or never, and requests without a token.
- Faults put into the server on purpose, one at a time. Of 150, the tests as they were caught 79.
  As they are now they catch 146; 24 of the faults had to be written anew, since the code they were
  in has changed. The four left change nothing that can be seen. Another 17, put into what was
  changed since, are all caught, and so are 19 of 20 put into the conditional read. The one left
  showed a condition that decided nothing, which is gone. Another 26, put into what the newer checks
  of the conditional read ask about, are all caught; before there were tests for that, 13 were. Of
  seven put into what is done about a lost body, six are caught, one of them only once its test had
  been made to hold an append half way; the seventh changes nothing that can be seen.
- The conformance suite of `fa12c8e`, against the server as it is deployed: 79 passed, 0 failed, 16
  skipped, with each store, on the stand-ins, on workerd under `wrangler dev --local` 4.177.0, and
  on 27 December against both deployments on Cloudflare. The server needed no change for it. Of its 95 checks four are new, all of the
  conditional read. Three passed: such a read is refused as any request is before anything is
  compared, a removed device's too, and a claiming append's envelope is matched at its number. The
  fourth is for a server that does not offer `read_have`, and is skipped here. The check of reads that
  match now also holds their pages to `max_page_batches` and `max_page_bytes`.
- The same suite against `f4f0cbf`, on 27 December: 79 passed, 0 failed, 16 skipped with each store, on
  the stand-ins, on workerd and on both deployments on Cloudflare. So it was with `sync` and the client
  of `84df51f`: every phase passed in all six, with the same requests and bytes.
- The same on 28 December with the client and suite of `8e85c56`, the server still that of `f4f0cbf`:
  `npm test` with 162 passing, and the suite with 79 passed, 0 failed and 16 skipped with each store, on
  workerd under `wrangler dev --local` and on both deployments on Cloudflare. Every scenario passed on
  both, and so did a soak; [below](#the-client-of-8e85c56).
- Later on 28 December with the client and suite of `1a09685`, against the same two deployments: the suite
  with 79 passed, 0 failed and 16 skipped on both, `sync` with the same 76 requests and bytes on both,
  `scheduled` with 183 requests with `durable-object` and 173 with `r2` (four syncs fewer while edits
  arrived and one fewer in the idle minute, on a busy computer), and ten minutes of `soak` with four devices
  on each, seeds 1798471930 and 1798473041: 466 and 457 edits, 263 and 246 syncs done, 1,992 and 2,079
  requests, and all five devices with the same rows and every file they name. Of the files, 202 and 258
  came, and 11 and 31 requests for one found it not there yet, some perhaps for the same file. That client
  asks again after 15 seconds, then 1, 4 and 16 minutes, and in the end none had to be asked for by hand,
  where after half an hour of `8e85c56` 5 and 20 had. For this the soak now calls `download` after each
  whole sync while any file waits; before, it did so only when one waited that had not been refused.
- On 28 December, 18:09 to 19:18 CST (29 December in UTC), with the client and suite of `180cc51`, against
  the same two deployments: the suite with 79 passed, 0 failed and 16 skipped on both, every scenario passed
  on both, files sent after their rows timed, and two soaks on each; [below](#the-client-of-180cc51).
- On 31 December, 08:20 to 09:08 UTC, with the client and suite of `8e4d52f`, both deployments made anew from the
  same code: every scenario but `late` passed on both, and a soak of half an hour on each; the suite with 79
  passed, 0 failed and 16 skipped with `durable-object`, and with `r2` one failure and then the same twice;
  [below](#the-client-of-8e4d52f). Before that all of it, `late` and five minutes of `soak` too, passed with each
  store on workerd under `wrangler dev --local`, and `npm test` with 164 of 164, two of them new.
- Later on 31 December, 15:05 to 15:14 UTC, with the client of `40d9401`, against the same two deployments, which
  were not made anew: the suite with 79 passed, 0 failed and 16 skipped on both at the first run, and `sync`,
  `refuse`, `rebuild` and `writers` on both; [below](#the-client-of-40d9401). Before that the suite and the first
  three passed with each store on workerd under `wrangler dev --local`.
- The conformance suite of `03f771f`, through the real client and `HttpTransport` over plain HTTP on
  loopback, against `07c1bec`: 76 passed, 0 failed, 15 skipped, with each store. The three checks more
  than in the suite of `acc8853`, which the lines below about `6f707fc` and `f61a6dc` are of, are those
  of the conditional read: matched, not matched, and malformed. A server that does not state
  `read_have` skips them, as `f61a6dc` does, with 73 passed and 18 skipped.
- **On Cloudflare itself**, deployed to `workers.dev` with Wrangler 4.177.0, once for each store:
  commit `6f707fc` on 26 December and `f61a6dc` on the 27th. Each time both passed: 73 passed, 0
  failed, 15 skipped. `982f74e`, later on the 27th, with the suite that has the three checks of the
  conditional read: 76 passed, 0 failed, 15 skipped, with each store. The R2 deployment of the 26th was bound to a bucket named differently from the
  one in `wrangler.r2.jsonc`. Cloudflare took the `exports` and `secrets.required` settings, and
  `workers.dev` let the client's `fongo-sync/0.1.0` user agent through. What the suite does not reach of
  the changes after `6f707fc`, such as the bounds on memory and on the time a body may take, is
  tested on the stand-ins only.
- **Devices that sync with each other**, with the harness's `sync` on 27 December, against `f61a6dc` on
  Cloudflare with each store and against the stand-ins with each: every phase passed in all four.
  Against `07c1bec`, with the client of `03f771f`, every phase passed with each store on the stand-ins
  and under `wrangler dev --local`, and then against `982f74e` on Cloudflare with each store. The
  counts are below. With the client of `fa12c8e` every phase passed again with each store, on the
  stand-ins only. Its counts are the same but for the bytes of two phases: 986 fewer up and down in e,
  and 986 fewer down when C joins in g. *Derived*: since `e3f8cf9` a deletion no longer sends the
  references it cleared.
- On workerd on this computer, under `wrangler dev --local` 4.177.0, on 26 December. `6f707fc`: 72
  passed, 1 failed, 15 skipped with each store. A chunk longer than any can be got a reset connection
  instead of `too_large`, which was the development proxy's doing, since the deployment passed. This
  `f61a6dc`, on the 27th: 73 passed, 0 failed, 15 skipped with each store. `07c1bec`, the same day: 76
  passed, 0 failed, 15 skipped with each store.

What the devices asked of the server on 27 December 2026. "Before" is `f61a6dc`, without the
conditional read: its bytes were the same, to the byte, with both stores, on Cloudflare and on the
stand-ins, and the last two columns are the seconds spent waiting for the answers of its two
deployments, one run each. "Now" is `07c1bec`, deployed as `982f74e`: the same, to the byte, with both
stores, on the stand-ins, on workerd and on Cloudflare. Requests and bytes up did not change.

| Phase | Requests | Bytes up | Bytes down, before | Bytes down, now | `durable-object`, before | `r2`, before |
|---|---:|---:|---:|---:|---:|---:|
| a. A creates the library | 3 | 743 | 1,101 | 1,135 | 0.5 | 0.3 |
| a. A sends 200 rows | 4 | 85,806 | 294 | 311 | 0.2 | 0.5 |
| b. B joins and receives them | 7 | 394 | 88,606 | 88,657 | 0.4 | 0.4 |
| b. B idle, the 200 rows last in the log | 2 | 0 | 86,093 | 302 | 0.1 | 0.2 |
| c. concurrent edits on A and B, 6 syncs | 19 | 718 | 177,458 | 4,513 | 0.7 | 1.8 |
| d. A sends a file's reference | 4 | 281 | 654 | 311 | 0.2 | 0.6 |
| d. A uploads its 6 MiB | 6 | 6,291,716 | 352 | 369 | 1.0 | 1.9 |
| d. B syncs and downloads it | 8 | 9 | 6,293,725 | 6,293,399 | 0.7 | 1.1 |
| e. B deletes 20 notes and a folder, 4 syncs | 12 | 2,580 | 10,349 | 4,775 | 0.4 | 1.0 |
| f. A idle | 2 | 0 | 2,857 | 302 | 0.1 | 0.1 |
| f. B idle | 2 | 0 | 2,857 | 302 | 0.1 | 0.1 |
| g. C joins and receives all rows | 7 | 394 | 92,990 | 93,041 | 0.3 | 0.6 |
| g. C downloads the file | 4 | 0 | 6,291,845 | 6,291,862 | 0.7 | 0.9 |
| h. A removes C | 2 | 45 | 1,709 | 1,726 | 0.1 | 0.1 |
| h. C syncs and is refused | 2 | 0 | 368 | 385 | 0.1 | 0.1 |
| all | 84 | 6,382,686 | 13,051,258 | 12,781,390 | 5.4 | 9.5 |

**A sync with nothing to do makes two requests**: the capabilities, which the Worker answers alone, and
a read of the log, which starts the Durable Object. It sends no body. It now receives 302 bytes,
whatever was changed last: 299 of capabilities and a page of 3, and with R2 the read touches no object.
Before, the page held the newest envelope, whole, which with R2 was a read there. It was 2,857 bytes
after the deletions, 86,093 while the 200 rows were last, and up to about 1 MiB for the largest envelope
here, in every idle sync of every device until something newer was sent. *Derived*: the 100,000
requests a day of Workers Free are 50,000 idle syncs, as before.

Since a read that matches does not look at the envelope's body, one that R2 has lost goes unnoticed
until a device that does not have it asks for it.

**With the client of `84df51f`**, later the same day, against `f4f0cbf`. That client reports no `settled`
while it knows of no file in the library, and remembers the device list with its credentials. Requests
and bytes are the same with both stores, on the stand-ins, on workerd and on Cloudflare; the seconds are
those spent waiting for the two deployments, one run each. "Before" is the table above.

| Phase | Requests, before | Requests, now | Bytes up | Bytes down | `durable-object` | `r2` |
|---|---:|---:|---:|---:|---:|---:|
| a. A creates the library | 3 | 3 | 743 | 1,135 | 0.4 | 0.4 |
| a. A sends 200 rows | 4 | 3 | 85,797 | 311 | 0.2 | 0.5 |
| b. B joins and receives them | 7 | 6 | 385 | 88,657 | 0.3 | 0.5 |
| b. B idle, the 200 rows last in the log | 2 | 2 | 0 | 302 | 0.1 | 0.1 |
| c. concurrent edits on A and B, 6 syncs | 19 | 16 | 691 | 4,513 | 0.9 | 1.6 |
| d. A sends a file's reference | 4 | 4 | 281 | 311 | 0.3 | 0.4 |
| d. A uploads its 6 MiB | 6 | 6 | 6,291,716 | 369 | 1.7 | 1.9 |
| d. B syncs and downloads it | 8 | 8 | 9 | 6,293,399 | 1.0 | 1.4 |
| e. B deletes 20 notes and a folder, 4 syncs | 12 | 12 | 1,594 | 3,789 | 0.6 | 0.9 |
| f. A idle | 2 | 2 | 0 | 302 | 0.1 | 0.1 |
| f. B idle | 2 | 2 | 0 | 302 | 0.1 | 0.1 |
| g. C joins and receives all rows | 7 | 7 | 394 | 92,055 | 0.5 | 0.6 |
| g. C downloads the file | 4 | 4 | 0 | 6,291,862 | 0.7 | 1.1 |
| h. A removes C | 2 | 2 | 45 | 1,726 | 0.1 | 0.1 |
| h. C syncs and is refused | 2 | 2 | 0 | 385 | 0.1 | 0.1 |
| all | 84 | 79 | 6,381,655 | 12,779,418 | 7.1 | 10.0 |

All five requests saved are `settled` reports, of 9 bytes each, from before the library had a file; the
other 986 bytes, once up and twice down, are those of the deletion that `fa12c8e` already saved. **The
remembered device list saves nothing here**, nor for any application that syncs by its stored identity:
`sync_stored` and `sync_stored_if_due` load the credentials from their store for each sync
(`crates/app/src/moving.rs`, `sync_stored_held`), an `IdentityFile` reads them from bytes, and the list
is not among the bytes. So each sync that receives another device's envelope asks for the list again. It
helps where one `Credentials`, or its clone, is used for sync after sync.

### What the other scenarios showed

On 27 December 2026, each with both stores, on the stand-ins and then on Cloudflare against `982f74e`
with the harness and client of this branch; `lost` with `r2` alone, and on workerd rather than the
stand-ins. All passed at the first run on Cloudflare. `pages`, `cut`,
`lost` and `expiry` asked for the same requests and bytes everywhere. No request was refused that was
not meant to be, and none failed that was not cut. Seconds are of one run. Each run makes two requests more as it begins, for the capabilities.

| Scenario | Store on Cloudflare | Requests | Bytes up | Bytes down | Seconds | of them waiting |
|---|---|---:|---:|---:|---:|---:|
| `pages` | `durable-object` | 486 | 5,456,242 | 10,959,606 | 57 | 24 |
| | `r2` | 486 | 5,456,242 | 10,959,606 | 86 | 52 |
| `cut` | `durable-object` | 49 | 27,264,990 | 14,687,762 | 54 | 9 |
| | `r2` | 49 | 27,264,990 | 14,687,762 | 56 | 11 |
| `writers` | `durable-object` | 2,814 | 336,272 | 2,889,170 | 186 | 140 |
| | `r2` | 2,356 | 279,713 | 2,513,165 | 187 | 258 |
| `scheduled` | `durable-object` | 261 | 17,389 | 106,661 | 269 | 13 |
| | `r2` | 250 | 17,079 | 104,165 | 270 | 24 |
| `lost`, as it was then | `r2` | 57 | 306,660 | 12,449 | 10 | 6 |
| `lost`, as it is, against `f4f0cbf` | `r2` | 69 | 307,659 | 18,091 | 13 | 8 |
| `expiry` | `durable-object` | 30 | 3,894 | 7,574 | 19 | 2 |
| | `r2` | 30 | 3,894 | 7,574 | 19 | 2 |

- **Pages.** B read 99 envelopes and C 101, each in four pages; six of 0.9 MB took two. That was 8
  requests for B's whole sync and 10 for C's, its join included.
- **Broken transfers.** The file of 14 MiB arrived byte for byte. The upload was cut 1, 2 and 4.15 MB
  into a chunk, and lost the answers to the last chunk and to the completion: 21.86 MB went up on the
  wire, the file and what had passed of the three chunks that were cut. A chunk that was stored was
  never sent again, its answer lost or not. The download, cut the same way and with its last chunk
  lost once it had come, took 23.99 MB. What is resumed is a chunk, never part of one. On Cloudflare
  R2 held exactly the four chunks and two envelopes afterwards: an upload cut part way leaves nothing.
- **Many writers.** With `durable-object` 1,095 edits went in 550 appends, with `r2` 921 in 458. No
  append was refused or sent again, no sync failed, and the log held each append once. The protocol
  has no append that loses a race: the server numbers them as they come. All five held the same rows
  after two more syncs each. A sync that sends and receives takes five requests: the capabilities,
  the log, the device list, the append, and `settled`, which it reports without any file in the library.
  With the client of `84df51f` it is four, without `settled`, as long as the library has no file; this
  scenario was not run again with it.
- **The scheduler.** With a sync 2 s after the last edit and every 15 s otherwise, 65 edits took 50
  syncs and 212 requests with `durable-object`, 47 and 201 with `r2`, and the devices agreed 13 s
  after the two minutes were over. A minute with nothing to do then cost the three 20 requests and 3,020 bytes. By
  the default policy, which syncs every 15 minutes, it cost 6 requests, one sync each as they opened.
  *Derived*: past that, 8 requests an hour for each device that stays open.
- **The scheduler with the client of `84df51f`**, against `f4f0cbf`:

  | | `durable-object`, before | now | `r2`, before | now |
  |---|---:|---:|---:|---:|
  | edits for two minutes: syncs | 50 | 49 | 47 | 47 |
  | their requests | 212 | 168 | 201 | 164 |
  | of these, the device list | | 33 | | 34 |
  | a minute with nothing to do: syncs | 10 | 10 | 10 | 11 |
  | their requests | 20 | 20 | 20 | 22 |
  | the whole scenario: requests | 261 | 215 | 250 | 213 |
  | bytes up | 17,389 | 16,826 | 17,079 | 16,680 |
  | bytes down | 106,661 | 106,041 | 104,165 | 107,593 |

  What was saved is again `settled`, of which not one was sent. The device list was fetched in two of
  three syncs. *Derived*: that is each one that received something, for the reason given above, and a
  scheduler that kept its credentials would ask for it a few times in all, some 30 requests fewer here.
  A sync with nothing to do still takes two requests and 302 bytes.
- **With the client of `a75e6d0`**, the same evening, against `f4f0cbf`: a `Library` keeps the
  credentials of its last sync while its store returns the same ones, and with them the device list.
  The suite passed as before on both, 79 and none failed. `sync` took 76 requests on each (79 with
  `84df51f`), 6,381,655 bytes up and 12,776,460 down. `scheduled`, one run each:

  | | `durable-object`, `84df51f` | `a75e6d0` | `r2`, `84df51f` | `a75e6d0` |
  |---|---:|---:|---:|---:|
  | edits for two minutes: syncs | 49 | 49 | 47 | 47 |
  | their requests | 168 | 138 | 164 | 133 |
  | a minute with nothing to do: requests | 20 | 20 | 22 | 20 |
  | the whole scenario: requests | 215 | 183 | 213 | 178 |
  | bytes down | 106,041 | 60,857 | 107,593 | 61,624 |

  This client also names rustls and the web PKI's roots whatever features of reqwest are on, and
  sends no request again that a server turned away over HTTP/2; these runs are the only ones that
  show it reaching a real `https://` address. `pages`, `cut`, `writers`, `lost` and `expiry` were
  not run with it.
- **A lost object.** The server answers `internal`, with status 500, for a chunk whose body is gone and
  for a page that would begin with such an envelope. Up to `982f74e` it did so for every page with one in
  it, so that a device that joined got no row at all. Since `f4f0cbf` a page ends before the lost
  envelope and says that more follow, which the contract allows; the device keeps what came before it,
  and its next request is refused. On Cloudflare, with the second of three envelopes lost, the device
  that had sent it noticed nothing and went on. One that joined got the row before it and nothing
  after it; each of its four syncs failed, and none sent its own edit. **So a lost envelope still stops
  every device that has not read past it, for good.** Since `f4f0cbf` the same envelope sent again is
  stored again under its number, where before it was only answered with that number: the harness did so
  by hand, and both devices then held every row. **Nothing in the client does it** (*derived*, from
  reading it): a device sends an append again only where the answer to it was lost, and it reads the log
  first, which fails at that envelope. After a lost chunk the rows arrived and the file did not:
  two downloads failed and the third set it aside to try later. The device that still had the file
  did not send it again, as the server goes on counting it complete; nothing repairs that either.
- **Tokens.** One that has run out, or is good for more than a day, is refused with `not_entitled`,
  and the application is told that the subscription could not be confirmed. The library lives on
  after its token: this server never lapses one, so a library whose subscription ends is untested.
- **The end of a library.** On workerd, with the clock moved eight days on, the alarms ran by
  themselves as the server started. They left of each library only the note that it was deleted, and
  no object in R2; every library then answered `library_deleted`. In a Durable Object the file that
  SQLite keeps did not shrink, its pages were only free.

### The client of `8e85c56`

On 28 December 2026, on Cloudflare, against `f4f0cbf`. All passed at the first run. `pages`,
`cut`, `writers`, `lost` and `expiry` had not been run with `a75e6d0`.

| Scenario | Store | Requests, before | Requests | Bytes up | Bytes down | Seconds | of them waiting |
|---|---|---:|---:|---:|---:|---:|---:|
| `sync` | `durable-object` | 76 | 76 | 6,381,655 | 12,776,460 | 26 | 5 |
| | `r2` | 76 | 76 | 6,381,655 | 12,776,460 | 27 | 8 |
| `pages` | `durable-object` | 486 | 374 | 5,455,153 | 10,955,796 | 48 | 16 |
| | `r2` | 486 | 374 | 5,455,153 | 10,955,796 | 71 | 39 |
| `cut` | `durable-object` | 49 | 48 | 27,264,981 | 14,687,762 | 80 | 8 |
| | `r2` | 49 | 48 | 27,264,981 | 14,687,762 | 89 | 11 |
| `writers` | `durable-object` | 2,814 | 1,851 | 354,410 | 1,745,341 | 185 | 75 |
| | `r2` | 2,356 | 1,525 | 290,514 | 1,554,607 | 186 | 195 |
| `scheduled` | `durable-object` | 183 | 183 | 16,760 | 60,725 | 269 | 8 |
| | `r2` | 178 | 185 | 16,826 | 62,088 | 269 | 17 |
| `lost` | `r2` | 69 | 68 | 307,659 | 17,105 | 12 | 6 |
| `expiry` | `durable-object` | 30 | 28 | 3,876 | 7,574 | 18 | 1 |
| | `r2` | 30 | 28 | 3,876 | 7,574 | 18 | 2 |

"Before" is `a75e6d0` for `sync` and `scheduled`, and the tables above for the rest.

- `sync` asked for the same requests and bytes as with `a75e6d0`. In `scheduled` with `r2` the devices made
  three syncs more within the same time, one of them in the idle minute.
- Where a library has no file, what is saved is the `settled` reports and the device list, which each
  device now fetches once. A sync that sends and receives takes three requests where it took five: 596 syncs
  of `writers` made 1,814 requests. Of these 25 were `settled` after all, and 20 of 1,488 with `r2`: a
  device that knows of no file reports each time the log has grown by a hundred, and five devices saw it
  grow by 592 and by 485.
- In `writers` again no append was refused or sent twice: 592 made a log of 592 envelopes, and 485 one of
  485.
- The end of a library was seen on workerd only, with the clock eight days ahead: both libraries asked
  after had left no object in the bucket and answered `library_deleted`. On Cloudflare no library is that
  old yet; there `ended` said of two of the same day that they live.

### What the soak showed

Half an hour of `soak` on each deployment, one after the other, four devices each:

| | `durable-object` | `r2` |
|---|---:|---:|
| seed | 1798450807 | 1798452692 |
| edits | 1,466 | 1,366 |
| syncs done, dropped, and with an append's answer lost | 778, 95, 59 | 754, 89, 66 |
| conflicts told | 31 | 26 |
| envelopes in the log | 686 | 660 |
| files sent, and received, by the four | 188, 690 | 159, 562 |
| requests | 6,158 | 5,720 |
| bytes up | 7,422,949 | 6,188,582 |
| bytes down | 22,259,648 | 20,590,682 |
| requests of a sync: median, mean and most | 4, 4.5, 7 | 4, 4.4, 7 |
| rows and files on all five in the end | 215, 31 | 233, 29 |

- **All five devices held the same rows and every file they name**, on both. No sync failed by itself, none
  reported a fault, a stop or a row left waiting. Of the appends whose answer was lost, at most two with
  `durable-object` and one with `r2` can have been sent again, by the counts of appends and envelopes; the
  device found the others in the log. Conflicts are told to the device that syncs second, whose edit is mostly the newer, so in all but two the
  local edit won.
- **A file asked for before it is on the server is not asked for again for an hour** by this client; that of
  `1a09685` asks again after 15 seconds. The devices here sent
  a row first and its file after it, and another device that synced in between was refused: 41 times with
  `durable-object` and 55 with `r2`, against 690 and 562 files that came. The soak then asked for those
  still missing with `fetch`, 5 and 20 of them, and got them at once. An application that waits for the
  scheduler alone shows such a file an hour late.
- **A device that joins also fetches the files of deleted rows**: 78 files where the rows name 31, and 69
  where they name 29. That is as documented, since a deleted row names its file until `Library::purge`,
  which the soak never calls. In a run on workerd the 12 files such a device held were the 5 of its rows and
  7 of deleted ones.
- Cloudflare's own count for both deployments on that day until then: 19,643 requests and no error but the
  requests that the soak itself gave up; 18,373 rows written in 7,571 requests to the objects with
  `durable-object` and 13,303 in 7,008 with `r2`.

### The client of `180cc51`

On 28 December 2026, 18:09 to 19:18 CST, on Cloudflare, against the server of `f4f0cbf`, which was not deployed
again. Both stores were run at the same time, on a computer that was busy with other tests, so the seconds
are longer than those above and say little. Everything passed at the first run. The computer's clock was right
this time: its offset was 0 s in every run. `npm test` passed again too, 162 of 162.

| Scenario | Store | Requests with `8e85c56` | Requests | Bytes up | Bytes down | Seconds | of them waiting |
|---|---|---:|---:|---:|---:|---:|---:|
| `sync` | `durable-object` | 76 | 76 | 6,381,655 | 12,776,460 | 42 | 17 |
| | `r2` | 76 | 76 | 6,381,655 | 12,776,460 | 38 | 12 |
| `pages` | `durable-object` | 374 | 374 | 5,455,153 | 10,955,796 | 75 | 27 |
| | `r2` | 374 | 374 | 5,455,153 | 10,955,796 | 89 | 44 |
| `cut` | `durable-object` | 48 | 48 | 27,264,981 | 14,687,762 | 86 | 12 |
| | `r2` | 48 | 48 | 27,264,981 | 14,687,762 | 83 | 14 |
| `writers` | `durable-object` | 1,851 | 1,775 | 338,369 | 1,665,549 | 186 | 99 |
| | `r2` | 1,525 | 1,391 | 264,694 | 1,430,294 | 185 | 258 |
| `scheduled` | `durable-object` | 183 | 186 | 16,970 | 61,477 | 269 | 9 |
| | `r2` | 185 | 173 | 16,534 | 60,236 | 270 | 26 |
| `lost` | `r2` | 68 | 68 | 307,659 | 17,105 | 15 | 9 |
| `expiry` | `durable-object` | 28 | 28 | 3,876 | 7,574 | 19 | 2 |
| | `r2` | 28 | 28 | 3,876 | 7,574 | 19 | 2 |

- Where the content is fixed, requests and bytes are the same to the byte as with `8e85c56`. `writers` and
  `scheduled` do as much as fits into their time. In `writers` no sync failed, and 566 and 441 appends made
  logs of 566 and 441 envelopes.
- `ended` said of a library of the same day on each store that it lives. No library's end was looked at: none
  is old enough on Cloudflare, and the run on workerd eight days ahead was not repeated.

**A file uploaded after its row**, which `3ab8bf3` made the client ask for again after 15 seconds, then 1, 4 and
16 minutes, where it waited an hour before. `late`, twice on each store: A sends a row that names a file of 300
KB and begins to upload the file 5 or 40 seconds later. B syncs at once and calls `download`, is told that the
file is not there, and calls again when its client is due to ask.

| The upload begins | B is refused | Store | From the end of the upload until B holds the file, six runs, in seconds | With a first wait of an hour (*derived*) |
|---|---:|---|---|---:|
| 5 s after the row | once | `durable-object` | 10.3, 10.3, 10.3, 10.4, 10.6, 11.1 | 3,595 |
| | | `r2` | 10.2, 10.3, 10.3, 10.4, 10.4, 10.7 | 3,595 |
| 40 s after the row | twice | `durable-object` | 35.3, 35.6, 35.6, 35.7, 35.7, 36.1 | 3,560 |
| | | `r2` | 35.3, 35.5, 35.5, 35.6, 35.7, 36.1 | 3,560 |

- The store makes no difference: the time is what is left of the client's wait, and half a second for the file.
  *Derived*: an upload that ends within 15 seconds of B's first try comes at most 15 seconds late, one within
  75 seconds at most a minute, one within five minutes and a quarter at most four, one within 21 minutes and a
  quarter at most 16, and a later one up to an hour or more, as before.
- **Nothing tells an application when to ask again.** `TransferReport` counts the files set aside in this run
  (`parked`) and those due now (`waiting`), `FileStatus` says that one was refused, and neither says when it is
  due or how often it was tried. `download` does not wait, and the scheduler moves no files. The times are
  in the client's own table alone, which `late` reads to check them.
- **"Again 15 seconds after a run that reports files `parked`", as the repository's README puts it, covers the
  first wait only.** B did just that with an upload 40 seconds late, once on each store: the runs at 0 and 15
  seconds set the file aside, the one at 30 seconds found nothing due and set nothing aside, and there B
  stopped, 10 seconds before the file was there. It then has to wait for the application's timer, or for a sync that brings
  other files. The run after the file was due, at 75 seconds, got it.
- So an application today has to keep the times itself: after a run that set files aside, call `download` 15
  seconds, 75 seconds, 5¼ minutes and 21¼ minutes later, whatever the runs between report, and once when it
  starts, since a restart forgets this. Or it calls on a short timer for as long as `queued_downloads_page`,
  which asks no server, lists a refused file.
- **What that costs.** A `download` with nothing due makes one request, for the capabilities, which the Worker
  answers alone, so it writes no row. A try that is refused makes two, and one that gets a file of one chunk three. *Derived*: a
  timer of 15 seconds makes 240 requests an hour for each device while a file is missing, 5,760 a day if it never
  comes, where the four times above make eight requests. `fetch` asks at once whatever the wait, two requests
  when refused, and got the file within a second of its upload, in three; but it is for one file, and the
  application would have to know when.

**Two soaks on each store**, of 30 and of 15 minutes, four devices, both stores at once with the same seed:

| | `durable-object`, 30 min | `r2`, 30 min | `durable-object`, 15 min | `r2`, 15 min |
|---|---:|---:|---:|---:|
| seed | 20261229 | 20261229 | 20270101 | 20270101 |
| edits | 1,392 | 1,348 | 701 | 666 |
| syncs done, dropped, and with an append's answer lost | 785, 103, 58 | 756, 103, 56 | 380, 49, 28 | 359, 52, 26 |
| conflicts told over an edited field | 31 | 34 | 17 | 11 |
| work told lost to a deletion | 51 | 44 | 6 | 23 |
| rows held back | 0 | 0 | 0 | 0 |
| envelopes in the log | 660 | 647 | 321 | 305 |
| files sent, and received, by the four | 176, 683 | 170, 653 | 82, 318 | 80, 317 |
| files not there yet when asked for | 49 | 58 | 22 | 19 |
| still missing at the end and asked for with `fetch` | 0 | 3 | 0 | 0 |
| requests | 6,103 | 5,940 | 2,976 | 2,861 |
| rows and files on all five in the end | 190, 27 | 178, 34 | 127, 14 | 122, 17 |

- **In all four, all five devices held the same rows and every file they name, with its hash**, and no upload
  or download was left for those files. No sync or transfer failed by itself, and none reported a fault, a stop
  or a row held back.
- **Work lost to a deletion**, which this client tells as a conflict over the row's `$deleted`: 124 reports, 46
  by the device that did the work and 78 by the one that deleted the row. In the two shorter soaks each of the 29 was traced to an edit on one device and
  a deletion on another that had not seen it, at most 10.9 s apart. The 95 of the longer ones were traced by an
  earlier form of that check, which also took an edit that had been written over since. All 95 had such a pair,
  but it proves less: one, a note added on D and deleted on B 27.5 s later, more likely met another edit.
  Whether any lost work went untold was not checked.
- Three reports, of two notes, were as traced of work nobody did by hand: a device deleted a folder, SQLite cleared the folder of the notes
  in it, and another device had deleted one of those notes. An application that shows each such conflict to its
  user would show these too.
- Of the files, 1,971 came and 148 requests found one not there yet. The soak calls `download` after each
  whole sync, every few seconds, so it does not depend on the times above.
- The device that joins at the end again fetched files of deleted rows too: 79 where the rows name 27.

Cloudflare counted 24,368 requests for both Workers on that UTC day until 19:21 CST, against 24,300 by the
harness's own tables with 590 for each run of the suite; 21,660 rows written with `durable-object` and 16,483 with `r2`.
It counts some minutes late.

Not run with this client: anything on workerd or, but for a few minutes of `soak` and `late` to try the
harness, on the stand-ins; the end of a library; a file whose upload ends past the second wait, so the waits of 4 and
16 minutes were not seen to run out; and notifications, which this server lacks.

### The client of `8e4d52f`

On 31 December 2026, on Cloudflare, against the server of `f4f0cbf`, deployed again at 08:20 UTC as version
`d05bd0d0` with `durable-object` and `ec98ba14` with `r2`. Both stores were run at the same time, on a computer
whose clock was right: its offset was 0 s in every run.

| Scenario | Store | Requests with `180cc51` | Requests | Bytes up | Bytes down | Seconds | of them waiting |
|---|---|---:|---:|---:|---:|---:|---:|
| `sync` | `durable-object` | 76 | 76 | 6,381,655 | 12,776,460 | 22 | 6 |
| | `r2` | 76 | 76 | 6,381,655 | 12,776,460 | 25 | 8 |
| `pages` | `durable-object` | 374 | 374 | 5,455,153 | 10,955,796 | 63 | 15 |
| | `r2` | 374 | 374 | 5,455,153 | 10,955,796 | 80 | 42 |
| `cut` | `durable-object` | 48 | 48 | 27,264,981 | 14,687,762 | 53 | 7 |
| | `r2` | 48 | 48 | 27,264,981 | 14,687,762 | 58 | 9 |
| `writers` | `durable-object` | 1,775 | 1,672 | 317,901 | 1,591,692 | 185 | 56 |
| | `r2` | 1,391 | 1,353 | 258,582 | 1,389,316 | 186 | 192 |
| `scheduled` | `durable-object` | 186 | 181 | 16,826 | 60,555 | 270 | 7 |
| | `r2` | 173 | 178 | 16,614 | 61,025 | 270 | 19 |
| `lost` | `r2` | 68 | 68 | 307,659 | 17,105 | 14 | 6 |
| `expiry` | `durable-object` | 28 | 28 | 3,876 | 7,574 | 19 | 1 |
| | `r2` | 28 | 28 | 3,876 | 7,574 | 19 | 2 |
| `refuse` | `durable-object` | new | 138 | 710,581 | 748,222 | 12 | 6 |
| | `r2` | new | 138 | 710,581 | 748,222 | 20 | 12 |
| `rebuild` | `durable-object` | new | 98 | 508,016 | 425,374 | 11 | 5 |
| | `r2` | new | 98 | 508,016 | 425,374 | 16 | 8 |

- Where the content is fixed, requests and bytes are again the same to the byte as with `180cc51`, on workerd
  too. `writers` and `scheduled` do as much as fits into their time. In `writers` no sync failed, and 529 and
  427 appends made logs of 529 and 427 envelopes.
- **The first run of the suite with `r2` failed**, begun within a minute of the deployment: one of the many small
  appends of the check "a page holds no more envelopes than max_page_batches" was answered `internal` with
  status 500. The server answers so for whatever throws, a failed write to R2 included. Its messages were not
  being watched then, so what threw is not known. Two more runs passed, with `wrangler tail` showing no error.
  A device whose append is answered so keeps its changes and sends them with a later sync.
- **What would be lost is counted right**, and a refused `leave` or `remake` asked the server for nothing but
  reads and one query, and changed neither the device nor the library. *Derived*: a refusal costs three
  requests, and one more where the server is asked which files it has complete, as for a `leave`.
- **A rebuilt device claims its files.** It claimed the four files its envelopes in the log name and that of the
  append still held up, which the client goes on remembering through a rebuild, in one request, and the last of
  these again once the append had arrived. In the tables of the local server that claim lies above the
  retirement of the file, which is void by it, so a server that deletes would keep the file. The one retirement
  left standing there is of the file that no row names any more.
- `ended` said of a library of the same day on each store that it lives. The alarms are not due before 3 January.

**A soak of half an hour on each store**, four devices, both at once with the same seed. "Before" are the soaks of
30 minutes with `180cc51`, which had another seed:

| | `durable-object`, before | `durable-object` | `r2`, before | `r2` |
|---|---:|---:|---:|---:|
| seed | 20261229 | 20261231 | 20261229 | 20261231 |
| edits | 1,392 | 1,346 | 1,348 | 1,269 |
| syncs done, dropped, and with an append's answer lost | 785, 103, 58 | 757, 98, 57 | 756, 103, 56 | 723, 94, 52 |
| conflicts told over an edited field | 31 | 33 | 34 | 28 |
| work told lost to a deletion | 51 | 47 | 44 | 56 |
| rows held back | 0 | 0 | 0 | 0 |
| envelopes in the log | 660 | 649 | 647 | 616 |
| files sent, and received, by the four | 176, 683 | 184, 715 | 170, 653 | 176, 687 |
| files not there yet when asked for | 49 | 56 | 58 | 49 |
| still missing at the end and asked for with `fetch` | 0 | 3 | 3 | 0 |
| requests | 6,103 | 6,162 | 5,940 | 5,835 |
| bytes up | | 7,912,755 | | 7,514,701 |
| bytes down | | 26,355,557 | | 24,856,482 |
| rows and files on all five in the end | 190, 27 | 216, 30 | 178, 34 | 198, 35 |

- **All five devices held the same rows and every file they name, with its hash**, on both, and no upload or
  download was left for those files. No sync or transfer failed by itself.
- All 103 reports of work lost to a deletion were traced to an edit and a deletion that had not seen each other. In the five
  minutes on workerd one of 12 was printed as `NOT EXPLAINED`. By the log it was a note moved on C 4.7 s after B had
  deleted it, unseen: the trace misses a pair where the deleted note had lost its folder to the folder's own
  deletion, which is recorded for the device that deleted the folder alone.
- `wrangler tail` showed two errors in the object with `r2` and none with `durable-object`: both were requests
  that the soak itself gave up.

The harness counted 17,000 requests for both Workers, and with some 590 for each of the four runs of the suite it
comes to 19,400.

Not run with this client: `late` on Cloudflare; the end of a library; and notifications, which this server lacks.

### The client of `40d9401`

Later on 31 December 2026, 15:07 to 15:14 UTC, on Cloudflare, against the versions deployed that morning: the
server's code did not change, nor did the contract or the suite. Both stores were run at the same time; the
clock's offset was 0 s in every run. Everything passed at the first run, and the harness needed no change.

| Scenario | Store | Requests with `8e4d52f` | Requests | Bytes up | Bytes down | Seconds | of them waiting |
|---|---|---:|---:|---:|---:|---:|---:|
| `sync` | `durable-object` | 76 | 76 | 6,381,655 | 12,776,460 | 21 | 6 |
| | `r2` | 76 | 76 | 6,381,655 | 12,776,460 | 25 | 10 |
| `refuse` | `durable-object` | 138 | 138 | 710,581 | 748,222 | 14 | 10 |
| | `r2` | 138 | 138 | 710,581 | 748,222 | 19 | 14 |
| `rebuild` | `durable-object` | 98 | 98 | 508,016 | 425,374 | 13 | 9 |
| | `r2` | 98 | 98 | 508,016 | 425,374 | 16 | 11 |
| `writers` | `durable-object` | 1,672 | 1,829 | 347,917 | 1,730,740 | 185 | 119 |
| | `r2` | 1,353 | 1,554 | 295,221 | 1,577,411 | 186 | 234 |

- Where the content is fixed, requests and bytes are the same to the byte as with `8e4d52f`, on workerd too. In
  `writers` no sync failed, and 584 and 492 appends made logs of 584 and 492 envelopes.
- **The `internal` of that morning did not come back.** The suite passed on both, and the scenarios got no answer
  of 500 or above. `wrangler tail` ran beside all of it and showed no exception, but it passed on only about a
  quarter of the requests, so an exception could be missed by it. The cause of the one in the morning is still
  not known.
- Cloudflare counted 5,232 requests for these runs, some 600 of them for each run of the suite, whose bytes the
  harness does not count, and 24,709 for both Workers on that UTC day until then.

What this client does anew is not asked for by any scenario: a leave without credentials, a leave from a library
the server deleted, and a move that stopped before the database moved. Not run with it: `pages`, `cut`,
`scheduled`, `lost`, `late`, `expiry` and `soak`; the end of a library; and notifications, which this server lacks.

A reviewer that had not written the server, another instance of the same kind of AI model, read it
against the contract and Cloudflare's documentation and tried to break it. It found a way to replay
an old request, a library that could outlive its time, and unbounded memory for unverified bodies,
and then that the bound on that memory let a stranger keep a device from being removed. A second
such reviewer then read the whole, the second store included. It found that a few held bodies
blocked a library's appends for minutes, that a clock set back after nonces were cleared out let an
old request in again, and that the bound on memory was for each library alone and left creates out.
All of these are fixed, each with a test that failed before. **The fixes of the second review have
had no review themselves, nor has the conditional read or what is done about a lost body.** None of this is a substitute for a review
by a person.

`local/platform.js` stands in for the platform. It follows the documentation, and so shares any
misreading of it. Unproven on Cloudflare are alarms and with them the end of a library; memory, CPU
and daily limits; how many libraries share an isolate; and all that the suite skips.

The alarms can be seen from 3 January 2027, 20:00 UTC, when the libraries of the scenarios above are
over. With `r2`, `local/bucket.js list c2873cf3bb48e3c9a3c23e32341871d5/` has to show nothing. Look
before anything asks the server about that library, since a request sets a lost alarm again. With
`durable-object`, `ended d23da46c566d1b5ae098e127a3661369` has to say `library_deleted`; it would do so
without the alarm too, and only the namespace's stored size in the dashboard tells the two apart.

## Limits

- No notifications. The capabilities say so; the client opens no such channel, and the suite cannot
  test one.
- It deletes no file before its library ends. It records claims, retirements and settled positions,
  and states no `blob_wait_days`.
- No limit on how often it is asked, and no bound on how many blob records a library has.
- No bound on device records. `max_devices` counts the devices not removed, and a removed one stays
  listed, so a listed device can grow the list without end by adding keys and removing them. At some
  2,520 records the list passes the 1 MiB of JSON that the client reads, and then no device can read
  it.
- A full chunk has to arrive within two minutes and an envelope within 30 seconds, which takes about
  280 kbit/s. The client itself would wait five minutes. One that takes longer is `rate_limited`, and
  so is every try after it. So is one that had to give way to newer ones, which more than nine full
  chunks at once in one isolate bring about by themselves. The contract has that code for how often
  requests are made, so this stretches it.
- A nonce is kept an hour longer than the contract asks, so that a clock set back by less lets nothing
  be sent again. One set back further does.
- The nonce of a refused create is kept in memory alone unless the library lists the key, so that a
  stranger can make the server store nothing. If the object is evicted in between, a repeat is
  judged afresh instead of answered `replayed_request`. This and the time a body may take are
  the known departures from the contract.
- Where the contract is unclear, it does as `TestServer` does (U1, U2, U6, U7, U9). It refuses a body
  that is too long after finding the device and before checking the signature (U3), and an append to
  a full log with `library_full` (U4).
- It refuses keys that are no point of the curve, or of small order, as `malformed_request`.
- Of the 16 skipped checks 15 are those the suite always leaves out: what the contract leaves unclear,
  and what cannot be seen from outside. The other is for a server that does not offer `read_have`.
- The contract is pinned. When protocol, testkit or self-hosting.md change, run both sets of tests
  again before trusting this server.
