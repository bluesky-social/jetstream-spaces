import { randomBytes } from "node:crypto";
import WebSocket from "ws";
import type { RawData } from "ws";
import { ProtocolError, internal, maxID, parseEnvelope, protocol, unavailable } from "./protocol.js";
import type { JSONObject } from "./protocol.js";

export type Respond = (value: JSONObject) => Promise<void>;
export type Handler = (method: string, params: string, respond: Respond, signal: AbortSignal) => Promise<void>;
type Pending = { resolve(value: JSONObject): void; reject(error: unknown): void };

/** Connection-local transport. ws serializes sends; all queued writes are bounded. */
export class Peer {
  readonly done: Promise<void>;
  closed = false;
  private readonly controller = new AbortController();
  private readonly pending = new Map<bigint, Pending>();
  private readonly handlers = new Set<Promise<void>>();
  private readonly writes = new Set<(error: unknown) => void>();
  private lastSent = 0n;
  private lastInbound = 0n;
  private pingTimer: ReturnType<typeof setInterval>;
  private pongTimer: ReturnType<typeof setTimeout> | undefined;
  private pingData: Buffer | undefined;
  private gracefulClosing = false;
  private readonly socketClosed: Promise<void>;
  private resolveDone!: () => void;

  constructor(private readonly socket: WebSocket, private readonly handler: Handler) {
    this.done = new Promise((resolve) => { this.resolveDone = resolve; });
    this.socketClosed = new Promise((resolve) => { socket.once("close", () => resolve()); });
    socket.on("message", (data, binary) => this.receive(data, binary));
    // ws already starts a protocol close for malformed/oversized frames. Let
    // that close frame reach the daemon before cleaning up the connection.
    socket.on("error", () => { if (socket.readyState !== WebSocket.CLOSING) this.close(); });
    socket.once("close", () => {
      this.gracefulClosing = false;
      this.close();
      for (const fail of [...this.writes]) fail(unavailable());
    });
    socket.on("pong", (data) => {
      if (this.pingData?.equals(data)) {
        clearTimeout(this.pongTimer);
        this.pongTimer = undefined;
        this.pingData = undefined;
      }
    });
    this.pingTimer = setInterval(() => {
      if (this.closed || this.pingData) return;
      this.pingData = randomBytes(8);
      this.pongTimer = setTimeout(() => this.close(), protocol.pongTimeoutMs);
      this.socket.ping(this.pingData, undefined, (error?: Error) => { if (error) this.close(); });
    }, protocol.pingIntervalMs);
    this.pingTimer.unref();
  }

  close(code?: number, reason = ""): void {
    if (this.closed) return;
    this.closed = true;
    this.gracefulClosing = code !== undefined && this.socket.readyState === WebSocket.OPEN;
    clearInterval(this.pingTimer);
    clearTimeout(this.pongTimer);
    if (this.gracefulClosing) {
      this.socket.close(code, reason);
      const deadline = setTimeout(() => this.socket.terminate(), 1000);
      deadline.unref();
      this.socket.once("close", () => clearTimeout(deadline));
    } else this.socket.terminate();
    this.controller.abort(unavailable());
    for (const pending of this.pending.values()) pending.reject(unavailable());
    this.pending.clear();
    if (!this.gracefulClosing) for (const fail of [...this.writes]) fail(unavailable());
    void Promise.allSettled([...this.handlers, this.socketClosed]).then(() => this.resolveDone());
  }

  async call(method: string, params: JSONObject, signal?: AbortSignal): Promise<JSONObject> {
    if (signal?.aborted) throw signal.reason;
    if (this.closed || this.pending.size >= protocol.maxOperations ||
        this.writes.size >= 2 * protocol.maxOperations) throw unavailable();
    if (this.lastSent === maxID) { this.close(); throw unavailable(); }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(unavailable()), protocol.requestTimeoutMs);
    const requestSignal = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
    // No await separates ID allocation and send: IDs follow ws's send order.
    const id = this.lastSent + 1n;
    const data = JSON.stringify({ id: id.toString(), method, params });
    if (Buffer.byteLength(data) > protocol.maxMessageBytes) { clearTimeout(timer); throw new ProtocolError("InvalidRequest"); }
    const result = new Promise<JSONObject>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
    });
    const abort = (): void => this.pending.get(id)?.reject(requestSignal.reason);
    requestSignal.addEventListener("abort", abort, { once: true });
    this.lastSent = id;
    // Short caller deadlines retire the call, without canceling a shared write.
    void this.write(data, this.controller.signal).catch(() => {
      this.pending.get(id)?.reject(unavailable());
      this.close();
    });
    try {
      const value = await result;
      requestSignal.throwIfAborted();
      return value;
    } finally {
      clearTimeout(timer);
      requestSignal.removeEventListener("abort", abort);
      this.pending.delete(id);
    }
  }

  private receive(data: RawData, binary: boolean): void {
    if (this.closed) return;
    if (binary) { this.close(1003, "text messages required"); return; }
    let message;
    try { message = parseEnvelope(data.toString()); }
    catch { this.close(1002, "invalid app message"); return; }
    if (!("method" in message)) {
      if (message.id > this.lastSent) { this.close(1002, "unsent response ID"); return; }
      const pending = this.pending.get(message.id);
      this.pending.delete(message.id);
      if (pending) {
        if ("error" in message) pending.reject(new ProtocolError(message.error));
        else pending.resolve(message.result);
      }
      return;
    }
    if (message.id <= this.lastInbound) { this.close(1002, "reused request ID"); return; }
    this.lastInbound = message.id;
    if (this.handlers.size >= protocol.maxOperations) {
      void this.write(JSON.stringify({ id: message.id.toString(), error: "Unavailable" }), this.controller.signal)
        .catch(() => this.close(1013, "request limit reached"));
      return;
    }
    // Reserve the operation before invoking user code, which can close the
    // connection synchronously (for example, after a failed socket send).
    const operation = Promise.resolve().then(() => this.handle(message.id, message.method, message.params));
    this.handlers.add(operation);
    void operation.finally(() => this.handlers.delete(operation));
  }

  private async handle(id: bigint, method: string, params: string): Promise<void> {
    const deadline = new AbortController();
    const timer = setTimeout(() => deadline.abort(unavailable()), protocol.requestTimeoutMs);
    const signal = AbortSignal.any([deadline.signal, this.controller.signal]);
    let active = true;
    let responded = false;
    let failure: unknown;
    const respond: Respond = async (value) => {
      if (!active || responded) throw new Error("appclient: response is no longer available");
      if (value === null || typeof value !== "object" || Array.isArray(value)) throw internal();
      const encoded = JSON.stringify({ id: id.toString(), result: value });
      if (Buffer.byteLength(encoded) > protocol.maxMessageBytes) throw internal();
      responded = true;
      await this.write(encoded, signal);
    };
    try { signal.throwIfAborted(); await this.handler(method, params, respond, signal); }
    catch (error) { failure = error; }
    finally { active = false; }
    try {
      if (!responded) {
        const code = failure instanceof ProtocolError ? failure.message : "InternalServerError";
        await this.write(JSON.stringify({ id: id.toString(), error: code }), signal);
      }
    } catch { /* The caller times out or the connection closes. */ }
    finally { clearTimeout(timer); }
  }

  /** Resolve only after ws reports write completion, never merely on enqueue. */
  private write(data: string, signal: AbortSignal): Promise<void> {
    if (signal.aborted) return Promise.reject(signal.reason);
    if (this.closed || this.socket.readyState !== WebSocket.OPEN ||
        this.writes.size >= 2 * protocol.maxOperations) return Promise.reject(unavailable());
    return new Promise((resolve, reject) => {
      let finished = false;
      const finish = (error?: unknown): void => {
        if (finished) return;
        finished = true;
        clearTimeout(timer);
        signal.removeEventListener("abort", abort);
        this.writes.delete(finish);
        if (error) reject(error); else resolve();
      };
      // Terminate before releasing a policy guard if a pending send expires.
      const abort = (): void => {
        if (this.gracefulClosing) return; // Keep the guard until send or close completes.
        this.close(); finish(unavailable());
      };
      const timer = setTimeout(() => {
        this.socket.terminate(); this.close(); finish(unavailable());
      }, protocol.requestTimeoutMs);
      this.writes.add(finish);
      signal.addEventListener("abort", abort, { once: true });
      try { this.socket.send(data, { binary: false }, (error) => { finish(error); if (error) this.close(); }); }
      catch (error) { finish(error); this.close(); }
    });
  }
}
