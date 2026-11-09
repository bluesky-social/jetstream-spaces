import { createHash, randomBytes } from "node:crypto";
import { decodeObject, internal, invalid, parseSpaceRef, protocol, unavailable } from "./protocol.js";
import type { Respond } from "./peer.js";

const snapshotTTL = 60_000;
type Snapshot = { id: string; revision: string; spaces: string[] };

/** Owns one traversal. The event loop protects state; busy rejects overlapping loads. */
export class CataloguePages {
  private snapshot: Snapshot | undefined;
  private expires = 0;
  private generation = 0;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private busy = false;

  constructor(private readonly list: (signal: AbortSignal) => Promise<readonly string[] | null | undefined>) {}

  clear(): void {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.snapshot = undefined;
    this.expires = 0;
  }

  private retain(snapshot: Snapshot): number {
    clearTimeout(this.timer);
    this.snapshot = snapshot;
    this.expires = Date.now() + snapshotTTL;
    const generation = ++this.generation;
    const id = snapshot.id;
    this.timer = setTimeout(() => this.discard(id, generation), snapshotTTL);
    this.timer.unref();
    return generation;
  }

  private discard(id: string, generation: number): void {
    if (this.snapshot?.id === id && this.generation === generation) this.clear();
  }

  async handle(raw: string, respond: Respond, signal: AbortSignal): Promise<void> {
    const input = decodeObject(raw, ["limit", "cursor"]);
    const limit = Object.hasOwn(input, "limit") ? input.limit : 100;
    if (typeof limit !== "number" || !Number.isInteger(limit) || limit < 1 || limit > 1000 ||
        (Object.hasOwn(input, "cursor") && typeof input.cursor !== "string")) throw invalid();
    if (this.busy) throw unavailable();
    this.busy = true;
    let released = false;
    const release = (): void => { if (!released) { released = true; this.busy = false; } };
    try {
      signal.throwIfAborted();
      let snapshot: Snapshot;
      let start = 0;
      let generation = 0;
      if (!Object.hasOwn(input, "cursor")) {
        this.clear();
        snapshot = await this.load(signal);
      } else {
        const encoded = input.cursor as string;
        if (encoded.length === 0 || encoded.length > 8192 || /[^A-Za-z0-9_-]/.test(encoded)) throw invalid();
        const cursor = decodeObject(Buffer.from(encoded, "base64url").toString("utf8"), ["s", "r", "a"]);
        if (typeof cursor.s !== "string" || cursor.s === "" || typeof cursor.r !== "string" ||
            typeof cursor.a !== "string" || cursor.a === "") throw invalid();
        if (Date.now() >= this.expires) this.clear();
        if (!this.snapshot || this.snapshot.id !== cursor.s || this.snapshot.revision !== cursor.r) throw invalid();
        snapshot = this.snapshot;
        // Locate the last returned reference without rescanning the catalogue.
        let low = 0, high = snapshot.spaces.length;
        while (low < high) {
          const middle = Math.floor((low + high) / 2);
          if (snapshot.spaces[middle]! < cursor.a) low = middle + 1;
          else high = middle;
        }
        if (snapshot.spaces[low] !== cursor.a || low + 1 >= snapshot.spaces.length) throw invalid();
        start = low + 1;
        generation = this.retain(snapshot);
      }
      const end = Math.min(start + limit, snapshot.spaces.length);
      const result: Record<string, unknown> = { spaces: snapshot.spaces.slice(start, end), revision: snapshot.revision };
      if (end < snapshot.spaces.length) {
        result.cursor = Buffer.from(JSON.stringify({ s: snapshot.id, r: snapshot.revision, a: snapshot.spaces[end - 1] })).toString("base64url");
      }
      if (Buffer.byteLength(JSON.stringify(result)) > protocol.maxMessageBytes) { this.clear(); throw internal(); }
      signal.throwIfAborted();
      if (result.cursor === undefined) this.clear();
      else if (!Object.hasOwn(input, "cursor")) generation = this.retain(snapshot);
      // Publish the continuation before writing: the next page can arrive as
      // soon as the daemon reads the reply, before the send callback completes.
      release();
      try { await respond(result); }
      catch (error) { this.discard(snapshot.id, generation); throw error; }
    } finally { release(); }
  }

  private async load(signal: AbortSignal): Promise<Snapshot> {
    try {
      const managed = await this.list(signal);
      signal.throwIfAborted();
      const spaces = (managed ?? []).map(parseSpaceRef).sort();
      const hash = createHash("sha256");
      for (const [index, space] of spaces.entries()) {
        if (index > 0 && spaces[index - 1] === space) throw internal();
        hash.update("\0").update(space);
      }
      return { id: randomBytes(20).toString("hex"), revision: hash.digest("hex"), spaces };
    } catch {
      if (signal.aborted) throw unavailable();
      throw internal();
    }
  }
}
