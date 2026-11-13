import { inspect } from 'node:util'
import { describe, expect, it } from 'vitest'
import {
  type ControllerOptions,
  SpaceSyncController,
} from '../src/controller.js'
import type { AppTransport } from '../src/transport.js'
import { staticProvider } from './fixtures/harness.js'
import { appUrl, isPrivateHost, parseBrokerSecret } from '../src/service.js'

describe('appUrl', () => {
  // C41
  it.each([
    ['http://127.0.0.1:3002', 'ws://127.0.0.1:3002/app'],
    ['http://localhost', 'ws://localhost/app'],
    ['http://10.0.0.2', 'ws://10.0.0.2/app'],
    ['http://[fe80::1]', 'ws://[fe80::1]/app'],
    ['http://127.0.0.1:1', 'ws://127.0.0.1:1/app'],
    ['http://127.0.0.1:65535', 'ws://127.0.0.1:65535/app'],
    ['http://127.0.0.1:3002/', 'ws://127.0.0.1:3002/app'],
    ['https://10.0.0.5', 'wss://10.0.0.5/app'],
    ['https://[::1]:443/', 'wss://[::1]:443/app'],
    ['http://localhost:3002', 'ws://localhost:3002/app'],
    ['HTTP://LOCALHOST:3002', 'ws://localhost:3002/app'],
    ['http://localhost:03002', 'ws://localhost:3002/app'],
    ['http://[::1]:3002', 'ws://[::1]:3002/app'],
    ['http://172.20.0.3:3002', 'ws://172.20.0.3:3002/app'],
    ['http://192.168.1.10:3002', 'ws://192.168.1.10:3002/app'],
    ['http://169.254.1.1:3002', 'ws://169.254.1.1:3002/app'],
    ['http://[fd00::1]:3002', 'ws://[fd00::1]:3002/app'],
    ['http://[fe80::1]:3002', 'ws://[fe80::1]:3002/app'],
    ['http://[::ffff:127.0.0.1]:3002', 'ws://[::ffff:7f00:1]:3002/app'],
  ])('maps %s to %s', (service, expected) => {
    expect(appUrl(service)).toBe(expected)
  })

  // C41. The Go client's localnet.LocalRootURL cases, and the spellings a URL
  // parser would otherwise normalize into acceptance.
  it.each([
    ['not a url', /root http\(s\) URL/],
    ['ftp://127.0.0.1', /root http\(s\) URL/],
    ['ws://localhost', /root http\(s\) URL/],
    ['http://user:pass@127.0.0.1:3002', /root http\(s\) URL/],
    ['http://127.0.0.1:3002/app', /root http\(s\) URL/],
    ['http://localhost/../', /root http\(s\) URL/],
    ['http://localhost/%2f', /root http\(s\) URL/],
    ['http://127.0.0.1:3002/?x=1', /root http\(s\) URL/],
    ['http://127.0.0.1:3002/?', /root http\(s\) URL/],
    ['http://localhost?', /root http\(s\) URL/],
    ['http://127.0.0.1:3002/#frag', /root http\(s\) URL/],
    ['http://localhost#', /root http\(s\) URL/],
    ['http://localhost\n', /root http\(s\) URL/],
    [' http://localhost', /root http\(s\) URL/],
    ['http://[localhost]', /root http\(s\) URL/],
    ['http://[127.0.0.1]', /host must be/],
    ['http://127.0.0.1:0', /port/],
    ['http://localhost:', /port/],
    ['http://localhost:65536', /port/],
    ['http://127.1', /host must be/],
    ['http://010.0.0.2', /host must be/],
    ['http://127.0.0.01', /host must be/],
    ['http://[fe80::1%en0]', /root http\(s\) URL/],
    ['http://[fe80::1%25en0]', /root http\(s\) URL/],
    ['http://localhost:99999', /port/],
    ['http://0.0.0.0', /host must be/],
    ['http://[::]', /host must be/],
    ['http://sync.example.com:3002', /host must be/],
    ['https://public.example', /host must be/],
    ['http://8.8.8.8:3002', /host must be/],
    ['http://172.32.0.1:3002', /host must be/],
    ['http://[2001:db8::1]:3002', /host must be/],
    ['http://[::ffff:8.8.8.8]:3002', /host must be/],
    ['http://localhost.example.com', /host must be/],
  ])('rejects %j', (service, message) => {
    expect(() => appUrl(service)).toThrow(message)
  })
})

describe('isPrivateHost', () => {
  it('reads literals as the Go client does', () => {
    expect(isPrivateHost('10.0.0.1')).toBe(true)
    expect(isPrivateHost('LocalHost')).toBe(true)
    expect(isPrivateHost('[::ffff:7f00:1]')).toBe(true)
    expect(isPrivateHost('10.0.0.256')).toBe(false)
    expect(isPrivateHost('010.0.0.1')).toBe(false)
    expect(isPrivateHost('10.0.0')).toBe(false)
    expect(isPrivateHost('[fe80::1%en0]')).toBe(false)
    expect(isPrivateHost('fe80::1')).toBe(false)
  })
})

describe('parseBrokerSecret', () => {
  it('accepts a token of visible ASCII as is, and does not trim one', () => {
    expect(parseBrokerSecret('s3cr3t-token')).toBe('s3cr3t-token')
    expect(() => parseBrokerSecret('s3cr3t-token\n')).toThrow(/trim/)
  })

  it.each([
    ['empty', ''],
    ['whitespace only', ' \n\t'],
    ['an inner space', 'abc def'],
    ['a control character', 'abc\u0001def'],
    ['non-ASCII', 'abcdéf'],
    ['DEL', 'abc\u007f'],
    ['a tab', 'bad\tsecret'],
    ['a carriage return', 'secret\r'],
    ['NUL', 'bad\u0000secret'],
    ['CJK', '界'],
  ])('rejects %s without echoing the secret', (_label, secret) => {
    let error: unknown
    try {
      parseBrokerSecret(secret)
    } catch (err) {
      error = err
    }
    expect(error).toBeInstanceOf(TypeError)
    if (secret.trim()) {
      expect((error as Error).message).not.toContain(secret.trim())
    }
  })
})

describe('SpaceSyncController options', () => {
  const service = 'http://127.0.0.1:3002'
  // Connects at once, and stays up until closed.
  const urls: string[] = []
  const headers: Record<string, string>[] = []
  const transport: AppTransport = {
    async *connect(url, opts) {
      urls.push(url)
      headers.push(opts.headers)
      opts.onConnect({ send: async () => {}, close: () => {} })
      await new Promise((resolve) =>
        opts.signal.addEventListener('abort', resolve, { once: true }),
      )
      opts.onDisconnect()
    },
  }

  // C41, C42
  it('validates its options before connecting', async () => {
    const start = (opts: Partial<ControllerOptions>) =>
      SpaceSyncController.startWithProvider(
        { service, brokerSecret: 'x', transport, ...opts },
        staticProvider(),
      )
    await expect(start({ brokerSecret: 'bad secret' })).rejects.toThrow(
      TypeError,
    )
    await expect(start({ service: 'http://example.com' })).rejects.toThrow(
      TypeError,
    )
    await expect(start({ requestTimeoutMs: 12_001 })).rejects.toThrow(
      RangeError,
    )
    await expect(start({ requestTimeoutMs: 0 })).rejects.toThrow(RangeError)
    await expect(start({ maxStartAttempts: 0 })).rejects.toThrow(RangeError)
    await expect(start({ maxStartAttempts: 1.5 })).rejects.toThrow(RangeError)
    for (const brokerSecret of [
      'secret\n',
      ' secret',
      'sec ret',
      'sec\tret',
      'sec\u0000ret',
      'sécret',
    ]) {
      const error = await start({ brokerSecret }).catch((err: unknown) => err)
      expect(error).toBeInstanceOf(TypeError)
      expect((error as Error).message).not.toContain(brokerSecret.trim())
    }
    for (const requestTimeoutMs of [-1, 12_000.5, Number.NaN, Infinity]) {
      await expect(start({ requestTimeoutMs })).rejects.toThrow(RangeError)
    }
    for (const service of ['http://8.8.8.8', 'http://localhost/app']) {
      await expect(start({ service })).rejects.toThrow(TypeError)
    }
    expect(urls).toEqual([])
    const controller = await start({})
    expect(urls).toEqual(['ws://127.0.0.1:3002/app'])
    await controller.close()
    // The bounds of (0, 12000] are accepted.
    for (const requestTimeoutMs of [12_000, 1]) {
      await (await start({ requestTimeoutMs })).close()
    }
  })

  // C42
  it('sends the broker secret as given, untrimmed', async () => {
    headers.length = 0
    const brokerSecret = '!~sec/ret+'
    const controller = await SpaceSyncController.startWithProvider(
      { service, brokerSecret, transport },
      staticProvider(),
    )
    expect(headers).toEqual([{ authorization: `Bearer ${brokerSecret}` }])
    await controller.close()
  })

  // C42
  it('never exposes the broker secret', async () => {
    const brokerSecret = 'very-secret-value'
    const controller = await SpaceSyncController.startWithProvider(
      { service, brokerSecret, transport },
      staticProvider(),
    )
    expect(JSON.stringify(controller)).not.toContain(brokerSecret)
    expect(Object.values(controller).join(' ')).not.toContain(brokerSecret)
    expect(
      Reflect.ownKeys(controller)
        .map((key) => String(Reflect.get(controller, key)))
        .join(' '),
    ).not.toContain(brokerSecret)
    expect(inspect(controller, { showHidden: true, depth: 5 })).not.toContain(
      brokerSecret,
    )
    await controller.close()
  })
})
