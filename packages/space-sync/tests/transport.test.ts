import type { LookupAddress, LookupOptions } from 'node:dns'
import { SocketError } from '@atproto/ws-client'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { SpaceSyncController } from '../src/controller.js'
import { isPrivateAddress } from '../src/service.js'
import {
  localLookup,
  resolveWebsocketOptions,
  websocketTransport,
} from '../src/transport.js'
import { BROKER_SECRET, Daemon } from './fixtures/daemon.js'
import { staticProvider } from './fixtures/harness.js'

type LookupCallback = (
  error: NodeJS.ErrnoException | null,
  address: string | LookupAddress[],
  family?: number,
) => void

// `dns.lookup` as the library sees it: the real one, unless a test answers
// for it (what a misconfigured `localhost` resolves to).
const dns = vi.hoisted(() => ({
  answer: undefined as
    | ((hostname: string) => { address: string; family: number } | undefined)
    | undefined,
  lookups: [] as string[],
}))
vi.mock('node:dns', async (importOriginal) => {
  const actual = await importOriginal<typeof import('node:dns')>()
  const lookup = (
    hostname: string,
    options: LookupOptions,
    callback: LookupCallback,
  ) => {
    dns.lookups.push(hostname)
    const answer = dns.answer?.(hostname)
    if (!answer) return actual.lookup(hostname, options, callback)
    if (options.all) return callback(null, [answer])
    callback(null, answer.address, answer.family)
  }
  return { ...actual, lookup, default: { ...actual, lookup } }
})

afterEach(() => {
  dns.answer = undefined
  dns.lookups.length = 0
})

describe('resolveWebsocketOptions', () => {
  // C11, C12
  it("defaults to the Go client's connection behavior", () => {
    const options = resolveWebsocketOptions()
    expect(options).toMatchObject({
      handshakeTimeoutMs: 12_000,
      maxReconnectSeconds: 5,
      stableConnectionMs: 20_000,
      heartbeat: { intervalMs: 20_000, timeoutMs: 10_000 },
    })
    expect(options.lookup).toBeTypeOf('function')
  })

  it('keeps what the caller sets', () => {
    const lookup = () => {}
    expect(
      resolveWebsocketOptions({ maxReconnectSeconds: 1, lookup }),
    ).toMatchObject({ maxReconnectSeconds: 1, lookup })
  })
})

describe('localLookup', () => {
  const resolve = (
    isLocal: (address: string) => boolean,
    options: object = {},
  ) =>
    new Promise<{ error: Error | null; address: unknown }>((done) => {
      localLookup(isLocal)('localhost', options, (error, address) =>
        done({ error, address }),
      )
    })

  it('resolves localhost to a local address', async () => {
    const { error, address } = await resolve(isPrivateAddress)
    expect(error).toBeNull()
    expect(isPrivateAddress(address as string)).toBe(true)
    const all = await resolve(isPrivateAddress, { all: true })
    expect(all.error).toBeNull()
    expect(Array.isArray(all.address)).toBe(true)
  })

  // C43
  it('fails when a resolved address is not local', async () => {
    const { error } = await resolve(() => false)
    expect(error?.message).toMatch(/outside the local network/)
  })
})

describe('isPrivateAddress', () => {
  it.each([
    ['127.0.0.1', true],
    ['10.1.2.3', true],
    ['192.168.0.10', true],
    ['169.254.0.1', true],
    ['::1', true],
    ['fd12::1', true],
    ['fe80::1', true],
    ['::ffff:127.0.0.1', true],
    ['8.8.8.8', false],
    ['2001:db8::1', false],
    ['::ffff:8.8.8.8', false],
    ['fe80::1%en0', false],
    ['not an address', false],
  ])('%s → %s', (address, expected) => {
    expect(isPrivateAddress(address)).toBe(expected)
  })
})

// C43
describe('a localhost resolving outside the local network', () => {
  it('fails each dial, and start() after maxStartAttempts of them', async () => {
    const daemon = await Daemon.start()
    try {
      const { port } = new URL(daemon.url)
      dns.answer = (hostname) =>
        hostname === 'localhost' ? { address: '8.8.8.8', family: 4 } : undefined
      const error = await SpaceSyncController.startWithProvider(
        {
          service: `http://localhost:${port}`,
          brokerSecret: BROKER_SECRET,
          transport: websocketTransport({ maxReconnectSeconds: 0.05 }),
          maxStartAttempts: 2,
        },
        staticProvider(),
      ).catch((err: unknown) => err)
      expect(error).toBeInstanceOf(SocketError)
      expect(String((error as SocketError).cause)).toMatch(
        /localhost resolves outside the local network/,
      )
      expect(dns.lookups.filter((h) => h === 'localhost')).toHaveLength(2)
      expect(daemon.upgrades).toEqual([])
    } finally {
      await daemon.close()
    }
  })
})
