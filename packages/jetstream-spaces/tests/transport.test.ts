import { describe, expect, it } from 'vitest'
import { resolveWebsocketOptions } from '../src/transport.js'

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
  })

  // C43
  it('leaves name resolution alone, as the Go client does', () => {
    expect(resolveWebsocketOptions()).not.toHaveProperty('lookup')
  })

  it('keeps what the caller sets', () => {
    const lookup = () => {}
    expect(
      resolveWebsocketOptions({ maxReconnectSeconds: 1, lookup }),
    ).toMatchObject({ maxReconnectSeconds: 1, lookup })
  })
})
