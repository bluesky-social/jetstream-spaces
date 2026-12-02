import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { JetstreamSpacesError } from '../src/errors.js'
import type { Authorization, AuthorizationRequest } from '../src/provider.js'
import { Daemon, type DaemonConnection } from './fixtures/daemon.js'
import { BOARD_A, type Harness, startHarness } from './fixtures/harness.js'

let daemon: Daemon
let harness: Harness | undefined
let requests: AuthorizationRequest[]

beforeEach(async () => {
  daemon = await Daemon.start()
  requests = []
})

afterEach(async () => {
  await harness?.stop()
  harness = undefined
  await daemon.close()
})

async function connect(
  answer: (
    request: AuthorizationRequest,
  ) => Authorization | JetstreamSpacesError,
): Promise<DaemonConnection> {
  harness = startHarness(daemon, {
    listManagedSpaces: () => [BOARD_A],
    getAuthorization: async (request, ctx) => {
      requests.push(request)
      const outcome = answer(request)
      if (outcome instanceof JetstreamSpacesError) throw outcome
      await ctx.respond(outcome)
    },
  })
  return daemon.nextConnection()
}

const ok = (): Authorization => ({
  delegationToken: 'jwt',
  grantId: 'grant-current',
})

describe('getAuthorization params', () => {
  // C28
  it('hands the provider a parsed space and the exclusions', async () => {
    const connection = await connect(ok)
    const reply = await connection.request('getAuthorization', {
      space: BOARD_A,
      excludeGrantIds: ['grant-old'],
    })
    expect(reply).toEqual({
      id: '1',
      result: {
        space: BOARD_A,
        delegationToken: 'jwt',
        grantId: 'grant-current',
      },
    })
    expect(requests).toHaveLength(1)
    expect(requests[0]?.space.toString()).toBe(BOARD_A)
    expect(requests[0]?.space.spaceDid).toBe('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa')
    expect(requests[0]?.excludeGrantIds).toEqual(['grant-old'])
  })
})

describe('getAuthorization results', () => {
  it('includes a client attestation when there is one', async () => {
    const connection = await connect(() => ({
      ...ok(),
      clientAttestation: 'attestation',
    }))
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toEqual({
      id: '1',
      result: {
        space: BOARD_A,
        delegationToken: 'jwt',
        grantId: 'grant-current',
        clientAttestation: 'attestation',
      },
    })
  })

  it.each([
    'SpaceNotManaged',
    'NoEligibleGrant',
    'InsufficientScope',
    'Unavailable',
  ] as const)('answers a provider refusal with %s', async (code) => {
    const connection = await connect(() => new JetstreamSpacesError(code))
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toEqual({
      id: '1',
      error: code,
    })
  })

  // C38. The Go client's TestAuthorizationResponseBounds outcomes.
  it.each([
    ['an empty delegation token', { delegationToken: '' }, 'Unavailable'],
    [
      'a delegation token over 8192 bytes',
      { delegationToken: 'é'.repeat(4097) },
      'Unavailable',
    ],
    [
      'a malformed delegation token',
      { delegationToken: 'jwt\ud800' },
      'Unavailable',
    ],
    ['an empty grant id', { grantId: '' }, 'InternalServerError'],
    [
      'a grant id over 256 code points',
      { grantId: '界'.repeat(257) },
      'InternalServerError',
    ],
    ['a malformed grant id', { grantId: 'grant\udfff' }, 'InternalServerError'],
    [
      'an attestation over 8192 bytes',
      { clientAttestation: 'a'.repeat(8193) },
      'InternalServerError',
    ],
    [
      // 4097 code units, 8194 bytes in UTF-8.
      'an attestation over 8192 bytes in UTF-8',
      { clientAttestation: 'é'.repeat(4097) },
      'InternalServerError',
    ],
    [
      'a malformed attestation',
      { clientAttestation: 'attestation\ud800' },
      'InternalServerError',
    ],
    ['an excluded grant', { grantId: 'excluded' }, 'NoEligibleGrant'],
  ] as const)(
    'refuses to send %s, answering %s',
    async (_label, override, code) => {
      let respondError: unknown
      harness = startHarness(daemon, {
        listManagedSpaces: () => [],
        getAuthorization: async (_request, ctx) => {
          try {
            await ctx.respond({ ...ok(), ...override })
          } catch (error) {
            respondError = error
            throw error
          }
        },
      })
      const connection = await daemon.nextConnection()
      expect(
        await connection.request('getAuthorization', {
          space: BOARD_A,
          excludeGrantIds: ['excluded'],
        }),
      ).toEqual({ id: '1', error: code })
      expect(respondError).toBeInstanceOf(Error)
      expect(connection.received.filter((m) => 'result' in m)).toEqual([])
    },
  )

  // C38
  it('sends the largest authorization the contract allows', async () => {
    const authorization = {
      delegationToken: 'x'.repeat(8192),
      grantId: '界'.repeat(256),
      clientAttestation: 'a'.repeat(8192),
    }
    const connection = await connect(() => authorization)
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toEqual({ id: '1', result: { space: BOARD_A, ...authorization } })
  })

  // C38
  it('sends the largest authorization in multi-byte characters', async () => {
    const authorization = {
      // 8192 bytes each in UTF-8.
      delegationToken: 'é'.repeat(4096),
      grantId: '😀'.repeat(255) + 'é',
      clientAttestation: '界'.repeat(2730) + 'é',
    }
    const connection = await connect(() => authorization)
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toEqual({ id: '1', result: { space: BOARD_A, ...authorization } })
  })

  // C38
  it('omits an empty attestation, as a public client does', async () => {
    const connection = await connect(() => ({ ...ok(), clientAttestation: '' }))
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toEqual({
      id: '1',
      result: {
        space: BOARD_A,
        delegationToken: 'jwt',
        grantId: 'grant-current',
      },
    })
  })

  it('answers with what the provider throws after a refusal', async () => {
    harness = startHarness(daemon, {
      listManagedSpaces: () => [],
      getAuthorization: async (_request, ctx) => {
        try {
          await ctx.respond({ ...ok(), grantId: 'excluded' })
        } catch {
          throw new JetstreamSpacesError('SpaceNotManaged')
        }
      },
    })
    const connection = await daemon.nextConnection()
    expect(
      await connection.request('getAuthorization', {
        space: BOARD_A,
        excludeGrantIds: ['excluded'],
      }),
    ).toEqual({ id: '1', error: 'SpaceNotManaged' })
  })

  // C39
  it('accepts respond() once, and only during the call', async () => {
    let retained: ((authorization: Authorization) => Promise<void>) | undefined
    let second: unknown
    harness = startHarness(daemon, {
      listManagedSpaces: () => [],
      getAuthorization: async (_request, ctx) => {
        retained = ctx.respond
        await ctx.respond(ok())
        second = await ctx.respond(ok()).catch((error: unknown) => error)
        // An error after the response does not replace it.
        throw new Error('private failure after responding')
      },
    })
    const connection = await daemon.nextConnection()
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toMatchObject({ result: { grantId: 'grant-current' } })
    expect(second).toBeInstanceOf(Error)
    await expect(retained?.(ok())).rejects.toBeInstanceOf(Error)
    await connection.request('noSuchMethod')
    expect(connection.received.filter((m) => m['id'] === '1')).toHaveLength(1)
  })

  // C38
  it('accepts a grant id of exactly 256 code points', async () => {
    const grantId = '😀'.repeat(256)
    const connection = await connect(() => ({ ...ok(), grantId }))
    expect(
      await connection.request('getAuthorization', { space: BOARD_A }),
    ).toMatchObject({
      result: { grantId },
    })
  })
})
