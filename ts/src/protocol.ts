import { getNodeValue, parseTree } from "jsonc-parser";
import type { Node, ParseError } from "jsonc-parser";

export const protocol = Object.freeze({
  path: "/app",
  subprotocol: "spacesync.app.v1",
  maxMessageBytes: 4 << 20,
  maxOperations: 256,
  requestTimeoutMs: 12_000,
  pingIntervalMs: 20_000,
  pongTimeoutMs: 10_000,
});

export const errorCodes = [
  "InvalidRequest", "MethodNotFound", "InternalServerError", "Unavailable",
  "SpaceNotManaged", "NoEligibleGrant", "InsufficientScope",
] as const;
export type ErrorCode = typeof errorCodes[number];
export type BackendErrorCode = "SpaceNotManaged" | "NoEligibleGrant" | "InsufficientScope" | "Unavailable";

/** A fixed wire error. Its message never includes backend details or tokens. */
export class ProtocolError extends Error {
  constructor(readonly code: ErrorCode) {
    super(errorCodes.includes(code) ? code : "InternalServerError");
    this.name = "ProtocolError";
  }
}

/** Throw from Backend.authorize to refuse authorization with a public code. */
export class BackendError extends Error {
  constructor(readonly code: BackendErrorCode) {
    super(code);
    this.name = "BackendError";
  }
}

export const invalid = (): ProtocolError => new ProtocolError("InvalidRequest");
export const unavailable = (): ProtocolError => new ProtocolError("Unavailable");
export const internal = (): ProtocolError => new ProtocolError("InternalServerError");
export type JSONObject = Record<string, unknown>;

function objectNode(source: string): Node {
  const errors: ParseError[] = [];
  const node = parseTree(source, errors, { disallowComments: true, allowTrailingComma: false });
  if (errors.length || !node || node.type !== "object") throw invalid();
  return node;
}

function unique(node: Node, recursive: boolean): void {
  if (node.type === "object") {
    const keys = new Set<string>();
    for (const property of node.children ?? []) {
      const key = property.children?.[0]?.value as string;
      if (keys.has(key)) throw invalid();
      keys.add(key);
    }
  }
  if (recursive) for (const child of node.children ?? []) unique(child, true);
}

/** Decode method parameters without accepting duplicate or unknown fields. */
export function decodeObject(source: string, allowed: readonly string[]): JSONObject {
  const node = objectNode(source);
  unique(node, true);
  const value = getNodeValue(node) as JSONObject;
  if (Object.keys(value).some((key) => !allowed.includes(key))) throw invalid();
  return value;
}

export type Envelope =
  | { id: bigint; method: string; params: string }
  | { id: bigint; result: JSONObject }
  | { id: bigint; error: ErrorCode };
export const maxID = (1n << 64n) - 1n;

export function parseEnvelope(source: string): Envelope {
  const node = objectNode(source);
  unique(node, false);
  const fields = getNodeValue(node) as JSONObject;
  const keys = Object.keys(fields);
  if (keys.some((key) => !["id", "method", "params", "result", "error"].includes(key))) throw invalid();
  if (typeof fields.id !== "string" || fields.id.length > 20 || !/^[1-9]/.test(fields.id) || /[^0-9]/.test(fields.id)) throw invalid();
  const id = BigInt(fields.id);
  if (id > maxID) throw invalid();
  const isObject = (value: unknown): value is JSONObject =>
    typeof value === "object" && value !== null && !Array.isArray(value);
  if (keys.length === 3 && typeof fields.method === "string" && fields.method !== "" &&
      isObject(fields.params) && !Object.hasOwn(fields, "result") && !Object.hasOwn(fields, "error")) {
    const params = node.children?.find((property) => property.children?.[0]?.value === "params")?.children?.[1];
    if (!params) throw invalid();
    return { id, method: fields.method, params: source.slice(params.offset, params.offset + params.length) };
  }
  if (keys.length === 2 && Object.hasOwn(fields, "result") && isObject(fields.result)) return { id, result: fields.result };
  if (keys.length === 2 && typeof fields.error === "string" && errorCodes.includes(fields.error as ErrorCode)) {
    return { id, error: fields.error as ErrorCode };
  }
  throw invalid();
}

/** Validate exactly the space-reference syntax used by the pinned Go client. */
export function parseSpaceRef(value: unknown): string {
  if (typeof value !== "string" || value.length > 8192) throw invalid();
  const match = /^at:\/\/([a-zA-Z0-9._:%-]+)\/space\/([a-zA-Z0-9.-]+)\/([a-zA-Z0-9_~.:-]{1,512})$/.exec(value);
  if (!match || match[0] !== value) throw invalid();
  const [, did = "", nsid = "", key = ""] = match;
  if (did.length > 2048 || !/^did:[a-z]+:[a-zA-Z0-9._:%-]*[a-zA-Z0-9._-]$/.test(did) ||
      nsid.length > 317 || !/^[a-zA-Z]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)+(\.[a-zA-Z]([a-zA-Z0-9]{0,62})?)$/.test(nsid) ||
      key === "." || key === "..") throw invalid();
  return value;
}

export function validText(value: unknown, maxBytes: number, maxCharacters = Infinity): value is string {
  return typeof value === "string" && Buffer.byteLength(value) <= maxBytes &&
    Buffer.from(value).toString("utf8") === value && [...value].length <= maxCharacters;
}
