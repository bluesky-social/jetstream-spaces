import { setTimeout as delay } from "node:timers/promises";
import { CataloguePages } from "./catalogue.js";
import { brokerURL, dial } from "./network.js";
import { Peer } from "./peer.js";
import type { Respond } from "./peer.js";
import { BackendError, ProtocolError, decodeObject, internal, invalid, parseSpaceRef, unavailable, validText } from "./protocol.js";

export interface AuthorizationRequest {
  readonly space: string;
  readonly excludeGrantIds: readonly string[];
}

/** Fresh proofs only. OAuth sessions and private keys remain in the app. */
export interface Authorization {
  delegationToken: string;
  grantId: string;
  clientAttestation?: string;
}

export type AuthorizationRespond = (authorization: Authorization) => Promise<void>;
type Awaitable<T> = T | Promise<T>;

export interface Backend {
  /** Return one immutable, consistent snapshot of unique valid space references. */
  listManagedSpaces(signal: AbortSignal): Awaitable<readonly string[] | null | undefined>;
  /**
   * Select an unexcluded consent with whole-space read scope and obtain fresh
   * proofs. Recheck membership, consent ID, version, and scope under your policy
   * guard, then await respond(value) before releasing that guard. Call respond
   * once during this invocation. Do not retain it or start detached work with it.
   * Throw BackendError to refuse. Calls overlap; honor signal cancellation.
   */
  authorize(request: AuthorizationRequest, respond: AuthorizationRespond, signal: AbortSignal): Awaitable<void>;
}

export interface Config {
  /** Local HTTP(S) root. The client connects to /app, without redirects or proxies. */
  syncURL: string;
  brokerSecret: string;
  backend: Backend;
}

/** Server-side app control client. Construction performs no network requests. */
export class Client {
  private readonly url: URL;
  private readonly secret: string;
  private readonly backend: Backend;
  private readonly catalogue: CataloguePages;
  private running = false;
  private peer: Peer | undefined;

  constructor(config: Config) {
    if (!config.backend || typeof config.backend.listManagedSpaces !== "function" || typeof config.backend.authorize !== "function") {
      throw new Error("appclient: backend is required");
    }
    if (typeof config.brokerSecret !== "string" || config.brokerSecret === "" || /[^\x21-\x7e]/.test(config.brokerSecret)) {
      throw new Error("appclient: invalid broker secret");
    }
    this.url = brokerURL(config.syncURL);
    this.secret = config.brokerSecret;
    this.backend = config.backend;
    this.catalogue = new CataloguePages(async (signal) => this.backend.listManagedSpaces(signal));
  }

  /** Reconnect until aborted. Shutdown cancels handlers and resolves this promise. */
  async run(signal: AbortSignal): Promise<void> {
    if (this.running) throw new Error("appclient: already running");
    this.running = true;
    let backoff = 250;
    try {
      while (!signal.aborted) {
        let peer: Peer | undefined;
        let started = 0;
        const stop = (): void => peer?.close();
        try {
          peer = await dial(this.url, this.secret, signal, (socket) =>
            new Peer(socket, (method, params, respond, requestSignal) => this.handle(method, params, respond, requestSignal)));
          this.peer = peer;
          started = Date.now();
          signal.addEventListener("abort", stop, { once: true });
          if (signal.aborted) peer.close();
          await peer.done;
        } catch { /* Connection failures retry without logging secrets. */ }
        finally {
          signal.removeEventListener("abort", stop);
          peer?.close();
          this.peer = undefined;
          this.catalogue.clear();
        }
        if (signal.aborted) break;
        if (started && Date.now() - started >= 20_000) backoff = 250;
        try { await delay(backoff, undefined, { signal }); }
        catch { break; }
        backoff = Math.min(backoff * 2, 5000);
      }
    } finally {
      this.catalogue.clear();
      this.peer = undefined;
      this.running = false;
    }
  }

  /** Success means durable hint acceptance, not membership or completed syncing. */
  async notifySpaceAvailable(space: string, signal?: AbortSignal): Promise<void> {
    parseSpaceRef(space);
    if (!this.peer || this.peer.closed) throw unavailable();
    await this.peer.call("notifySpaceAvailable", { space }, signal);
  }

  private async handle(method: string, raw: string, respond: Respond, signal: AbortSignal): Promise<void> {
    switch (method) {
      case "listManagedSpaces": return this.catalogue.handle(raw, respond, signal);
      case "getAuthorization": return this.authorize(raw, respond, signal);
      default: throw new ProtocolError("MethodNotFound");
    }
  }

  private async authorize(raw: string, respond: Respond, signal: AbortSignal): Promise<void> {
    if (Buffer.byteLength(raw) > 16 << 10) throw invalid();
    const input = decodeObject(raw, ["space", "excludeGrantIds"]);
    const space = parseSpaceRef(input.space);
    const excluded = Object.hasOwn(input, "excludeGrantIds") ? input.excludeGrantIds : [];
    if (!Array.isArray(excluded) || excluded.length > 8 || excluded.some((id) => !validText(id, Infinity, 256))) throw invalid();
    let active = true, called = false, responded = false;
    let callbackFailure: unknown;
    const callback: AuthorizationRespond = async (value) => {
      if (!active || called) throw new Error("appclient: authorization callback is no longer available");
      called = true;
      try {
        if (!value || !validText(value.delegationToken, 8192) || value.delegationToken === "") throw new BackendError("Unavailable");
        if (!validText(value.grantId, Infinity, 256) || value.grantId === "" ||
            (value.clientAttestation !== undefined && !validText(value.clientAttestation, 8192))) throw internal();
        if (excluded.includes(value.grantId)) throw new BackendError("NoEligibleGrant");
        const result: Record<string, unknown> = { space, delegationToken: value.delegationToken, grantId: value.grantId };
        if (value.clientAttestation) result.clientAttestation = value.clientAttestation;
        if (Buffer.byteLength(JSON.stringify(result)) > 64 << 10) throw internal();
        signal.throwIfAborted();
        responded = true;
        // Await the physical write while the app still owns its policy guard.
        await respond(result);
      } catch (error) { callbackFailure = error; throw error; }
    };
    let failure: unknown;
    try { await this.backend.authorize({ space, excludeGrantIds: [...excluded] }, callback, signal); }
    catch (error) { failure = error; }
    finally { active = false; }
    if (responded) return;
    failure = failure ?? callbackFailure;
    if (failure instanceof BackendError && ["SpaceNotManaged", "NoEligibleGrant", "InsufficientScope", "Unavailable"].includes(failure.code)) {
      throw new ProtocolError(failure.code);
    }
    throw internal();
  }
}
