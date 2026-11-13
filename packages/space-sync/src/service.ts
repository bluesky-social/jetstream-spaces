import ipaddr from 'ipaddr.js'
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
      'space-sync: brokerSecret must be a nonempty token of visible ASCII characters (no whitespace, control characters, or non-ASCII; trim the --broker-token-file contents)',
    )
  }
  return secret
}

// `http(s)://<host>[:<port>][/]` and nothing else, checked on the spelling
// given, as the Go client checks it: the URL parser would otherwise quietly
// normalize a path (`/../`), an empty query or port, surrounding whitespace,
// or a non-literal IP (`127.1`).
const ROOT_URL_RE =
  /^(https?):\/\/(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9.-]+)(?::([0-9]*))?\/?$/i

/**
 * The control WebSocket URL for the daemon's private root: `http:` becomes
 * `ws:`, `https:` becomes `wss:`, then the host, the port if one was given
 * (even the scheme's default), and the path `/app`.
 *
 * The root must be an http(s) URL with no credentials, path, query, or
 * fragment, an optional port in 1-65535, and a host that is `localhost` or
 * a literal loopback, private, or link-local address: the private listener
 * serves every managed space, and the broker secret may travel over plain
 * HTTP.
 */
export function appUrl(service: string): string {
  const match = ROOT_URL_RE.exec(service)
  if (!match) {
    throw new TypeError(
      'space-sync: service must be a root http(s) URL, without credentials, path, query, or fragment',
    )
  }
  const [, scheme = '', host = '', port] = match
  if (port !== undefined && !(Number(port) >= 1 && Number(port) <= 65535)) {
    throw new TypeError('space-sync: service port must be in 1-65535')
  }

  if (!isPrivateHost(host)) {
    throw new TypeError(
      'space-sync: service host must be localhost or a literal loopback, private, or link-local IP address',
    )
  }
  // The URL parser normalizes the host (case, IPv6 spelling), but would also
  // drop a default port (`:443` on wss): the port is appended as given.
  const ws = scheme.toLowerCase() === 'https' ? 'wss:' : 'ws:'
  const { hostname } = new URL(`${ws}//${host}`)
  return `${ws}//${hostname}${port === undefined ? '' : `:${Number(port)}`}${APP_PATH}`
}

const PRIVATE_RANGES: ReadonlySet<string> = new Set([
  'loopback',
  'private', // 10/8, 172.16/12, 192.168/16
  'uniqueLocal', // fc00::/7
  'linkLocal', // 169.254/16, fe80::/10
])

/**
 * Whether `host`, as spelled in a URL (IPv6 in brackets), is `localhost` or
 * a literal loopback, private, or link-local address, with the Go client's
 * reading of a literal: four-part dotted decimal IPv4 (no `127.1`, no leading
 * zero), IPv6 without a zone, IPv4-mapped IPv6 judged by its IPv4 address.
 */
export function isPrivateHost(host: string): boolean {
  if (host.toLowerCase() === 'localhost') return true
  if (host.startsWith('[') && host.endsWith(']')) {
    const literal = host.slice(1, -1)
    return ipaddr.IPv6.isValid(literal) && isPrivateAddress(literal)
  }
  return ipaddr.IPv4.isValidFourPartDecimal(host) && isPrivateAddress(host)
}

/**
 * Whether an IP address (IPv6 without brackets, as DNS resolves it) is a
 * loopback, private, or link-local address. IPv6 zones are refused, as Go's
 * netip does; IPv4-mapped IPv6 is judged by its IPv4 address.
 */
export function isPrivateAddress(literal: string): boolean {
  if (literal.includes('%') || !ipaddr.isValid(literal)) return false
  let address = ipaddr.parse(literal)
  if (
    address.kind() === 'ipv6' &&
    (address as ipaddr.IPv6).isIPv4MappedAddress()
  ) {
    address = (address as ipaddr.IPv6).toIPv4Address()
  }
  return PRIVATE_RANGES.has(address.range())
}
