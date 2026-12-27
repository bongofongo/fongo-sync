// How much memory bodies may hold until each is known to be a device's own. `PATIENCE` in wire.js has
// the amounts.

import { PATIENCE, refuse } from "./wire.js";

/** The memory that unverified bodies of one kind hold, of one library or of the whole isolate. */
export class Share {
  #held = 0;
  // In the order their first bytes came.
  #arriving = new Set();

  constructor(kind, scope) {
    Object.assign(this, { kind, scope });
  }

  /**
   * Makes room for `bytes` more of `claim`. Where there is none the oldest body still arriving
   * gives way, not the newcomer: otherwise a few bodies held open would keep all others out for
   * as long as they may take. One that has arrived is about to be verified, and stays.
   */
  makeRoom(claim, bytes) {
    while (this.#held + bytes > PATIENCE[this.kind][this.scope]) {
      const oldest = this.#arriving.values().find((other) => other !== claim);
      (oldest ?? refuse("rate_limited")).drop();
    }
  }

  take(claim, bytes) {
    this.#held += bytes;
    this.#arriving.add(claim);
  }

  arrived(claim) {
    this.#arriving.delete(claim);
  }

  giveBack(claim, bytes) {
    this.#held -= bytes;
    this.#arriving.delete(claim);
  }
}

/** The shares of `scope`, by kind. */
export function sharesOf(scope) {
  const kinds = Object.keys(PATIENCE).filter((kind) => PATIENCE[kind][scope]);
  return Object.fromEntries(kinds.map((kind) => [kind, new Share(kind, scope)]));
}

/** The shares of all libraries in this isolate, and of the creates the Worker reads, together. */
export const ISOLATE = sharesOf("isolate");

/** What one body takes of each of `shares`, from its first byte until it is verified or refused. */
export class Claim {
  #shares;
  #bytes = 0;
  #isDropped = false;
  /** Called when the body has to give way to a newer one. */
  onDrop = () => {};

  constructor(...shares) {
    this.#shares = shares;
  }

  /**
   * Called before the memory is taken, and may refuse it. A part may have come just before its body
   * was dropped, and must not push out others.
   */
  take(bytes) {
    if (this.#isDropped) refuse("rate_limited");
    for (const share of this.#shares) share.makeRoom(this, bytes);
    for (const share of this.#shares) share.take(this, bytes);
    this.#bytes += bytes;
  }

  arrived() {
    for (const share of this.#shares) share.arrived(this);
  }

  drop() {
    this.#isDropped = true;
    this.release();
    this.onDrop();
  }

  release() {
    for (const share of this.#shares) share.giveBack(this, this.#bytes);
    this.#bytes = 0;
  }
}
