import { lookup } from "node:dns";
import { isIP } from "node:net";
import type { LookupFunction } from "node:net";
import ipaddr from "ipaddr.js";
import WebSocket from "ws";
import { protocol, unavailable } from "./protocol.js";

export function isLocalHost(host: string): boolean {
  if (host.toLowerCase() === "localhost") return true;
  if (!isIP(host) || host.includes("%")) return false;
  let address = ipaddr.parse(host);
  if (address.kind() === "ipv6" && (address as ipaddr.IPv6).isIPv4MappedAddress()) {
    address = (address as ipaddr.IPv6).toIPv4Address();
  }
  return ["loopback", "private", "uniqueLocal", "linkLocal"].includes(address.range());
}

export function brokerURL(raw: string): URL {
  // Check the original spelling before WHATWG URL normalization can erase a
  // path, empty query, credentials, or a nonliteral spelling of an IP address.
  const parts = /^(https?):\/\/(\[[^\]]+\]|[^/:?#@]+)(?::([0-9]+))?\/?$/.exec(raw);
  const host = parts?.[2]?.replace(/^\[|\]$/g, "");
  if (!host || parts?.[0] !== raw || (parts[2]?.startsWith("[") && isIP(host) !== 6) || !isLocalHost(host) || (parts?.[3] !== undefined &&
      (Number(parts[3]) < 1 || Number(parts[3]) > 65535))) throw new Error("appclient: invalid private sync URL");
  const url = new URL(raw);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.pathname = protocol.path;
  return url;
}

// Only localhost reaches DNS. Check its actual resolved address before dialing.
const localLookup: LookupFunction = (host, options, callback) => {
  lookup(host, options, (error, address, family) => {
    if (error) return callback(error, address, family);
    if (Array.isArray(address)) {
      if (!address.every((entry) => isLocalHost(entry.address))) return callback(new Error("nonlocal broker address"), [], 0);
    } else if (!isLocalHost(address)) return callback(new Error("nonlocal broker address"), "", 0);
    callback(null, address, family);
  });
};

export function dial<T>(url: URL, secret: string, signal: AbortSignal, opened: (socket: WebSocket) => T): Promise<T> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(url, protocol.subprotocol, {
      headers: { Authorization: `Bearer ${secret}` },
      handshakeTimeout: protocol.requestTimeoutMs,
      maxPayload: protocol.maxMessageBytes,
      perMessageDeflate: false,
      followRedirects: false,
      agent: false,
      lookup: localLookup,
    });
    const abort = (): void => { socket.terminate(); reject(signal.reason); };
    const cleanup = (): void => signal.removeEventListener("abort", abort);
    signal.addEventListener("abort", abort, { once: true });
    // Keep an error listener throughout the handoff to Peer, including aborts
    // during a handshake. Never surface a transport error containing credentials.
    socket.on("error", () => { cleanup(); reject(unavailable()); });
    socket.once("close", () => { cleanup(); reject(unavailable()); });
    socket.once("open", () => {
      cleanup();
      if (signal.aborted || socket.protocol !== protocol.subprotocol) {
        socket.terminate(); reject(unavailable());
      } else {
        // Install the reader during open. ws can emit messages from the same
        // packet before an awaiting caller resumes on the next microtask.
        try { resolve(opened(socket)); }
        catch (error) { socket.terminate(); reject(error); }
      }
    });
  });
}
