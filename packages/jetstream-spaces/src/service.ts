import { APP_PATH } from './protocol.js'

// The contract's broker secret: a nonempty token of visible ASCII (33-126).
const BROKER_SECRET_RE = /^[\x21-\x7e]+$/

/**
 * Validates the broker secret: the trimmed contents of the daemon's
 * `--broker-token-file`. Like the Go client, it does not trim for you: a
 * stray newline is an error, not a silently different secret. Never echoes
 * the secret in an error.
 */
export function parseBrokerSecret(secret: string): string {
  if (!BROKER_SECRET_RE.test(secret)) {
    throw new TypeError(
      'jetstream-spaces: brokerSecret must be a nonempty token of visible ASCII characters (no whitespace, control characters, or non-ASCII; trim the --broker-token-file contents)',
    )
  }
  return secret
}

// `http(s)://<host>[:<port>][/]` and nothing else, checked on the spelling
// given, as the Go client checks it: the URL parser would otherwise quietly
// normalize a path (`/../`), an empty query or port, or surrounding
// whitespace.
const ROOT_URL_RE =
  /^(https?):\/\/(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+)(?::([0-9]*))?\/?$/i

/**
 * The control WebSocket URL for the daemon's private root: `http:` becomes
 * `ws:`, `https:` becomes `wss:`, then the host, the port if one was given
 * (even the scheme's default), and the path `/app`.
 *
 * The root must be an http(s) URL with no credentials, path, query, or
 * fragment, and an optional port in 1-65535. Like the Go client, it does not
 * restrict the host: keep the daemon's private listener on loopback or an
 * internal network, since it serves every managed space and the broker
 * secret may travel over plain HTTP.
 */
export function appUrl(service: string): string {
  const match = ROOT_URL_RE.exec(service)
  if (!match) {
    throw new TypeError(
      'jetstream-spaces: service must be a root http(s) URL, without credentials, path, query, or fragment',
    )
  }
  const [, scheme = '', host = '', port] = match
  if (port !== undefined && !(Number(port) >= 1 && Number(port) <= 65535)) {
    throw new TypeError('jetstream-spaces: service port must be in 1-65535')
  }

  // The URL parser would drop a default port (`:443` on wss): the port is
  // appended as given.
  const ws = scheme.toLowerCase() === 'https' ? 'wss:' : 'ws:'
  const hostname = parseHost(ws, host)
  if (hostname === undefined) {
    throw new TypeError(
      'jetstream-spaces: service host must be a DNS name, a dotted-decimal IPv4 address, or a bracketed IPv6 address',
    )
  }
  return `${ws}//${hostname}${port === undefined ? '' : `:${Number(port)}`}${APP_PATH}`
}

// The host as the URL parser reads it, lowercased. The parser reads a name
// made of numbers as an IPv4 address in any form (`127.1`, octal
// `010.0.0.2`, hex), where Go hands the name as spelled to the resolver:
// such a host is refused rather than dialed somewhere else. An IPv6 literal
// may come back respelled (`[::ffff:7f00:1]`), as the same address.
function parseHost(ws: string, host: string): string | undefined {
  let hostname: string
  try {
    hostname = new URL(`${ws}//${host}`).hostname
  } catch {
    return undefined
  }
  return host.startsWith('[') || hostname === host.toLowerCase()
    ? hostname
    : undefined
}
