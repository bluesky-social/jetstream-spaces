import { Keyset } from '@atproto/jwk'
import { JoseKey } from '@atproto/jwk-jose'
import {
  type OAuthClient,
  type OAuthSession,
  FetchRequestError,
  TokenRefreshError,
  TokenRevokedError,
} from '@atproto/oauth-client'
import { createHash } from 'node:crypto'
import { parseSpaceToken } from '@atproto/space'
import { type DidString, SpaceRef } from '@atproto/syntax'
import { afterEach, describe, expect, it } from 'vitest'
import {
  type AuthorizerOptions,
  OAuthAuthorizer,
  ReaderError,
  grantIdOf,
} from '../src/authorizer.js'
import { JetstreamSpacesController } from '../src/controller.js'
import { JetstreamSpacesError } from '../src/errors.js'
import type { Authorization, AuthorizationContext } from '../src/provider.js'
import { BROKER_SECRET, Daemon } from './fixtures/daemon.js'

const OWNER = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'
const READER = 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb'
const OTHER = 'did:plc:cccccccccccccccccccccccc'
const SPACE = SpaceRef.parse(`at://${OWNER}/space/com.example.board/one`)
const CLIENT_ID = 'https://boards.example/oauth-client-metadata.json'
const SCOPE = 'atproto space:com.example.board?action=read'

interface FakeSession {
  /** Granted scope. */
  scope?: string
  /** The DPoP public key: replaced by new consent. */
  jwk?: Record<string, unknown> | undefined
  /** Answers com.atproto.space.getDelegationToken. Default: a fresh token. */
  pds?: () => Response | Promise<Response>
  restoreError?: unknown
}

let keys = 0
function dpopJwk(): Record<string, unknown> {
  keys++
  return { kty: 'EC', crv: 'P-256', x: `x-${keys}`, y: `y-${keys}`, kid: 'k' }
}

// Stands in for an OAuthClient: only what the authorizer reads.
class FakeOAuth {
  readonly clientMetadata: OAuthClient['clientMetadata']
  readonly keyset?: Keyset
  readonly sessions = new Map<string, FakeSession>()
  readonly delegations: { did: string; space: string }[] = []

  constructor(keyset?: Keyset) {
    if (keyset) this.keyset = keyset
    this.clientMetadata = {
      client_id: CLIENT_ID,
      token_endpoint_auth_method: keyset ? 'private_key_jwt' : 'none',
    } as unknown as OAuthClient['clientMetadata']
  }

  signIn(did: string, session: FakeSession = {}): void {
    this.sessions.set(did, { jwk: dpopJwk(), ...session })
  }

  async restore(did: string): Promise<OAuthSession> {
    const fake = this.sessions.get(did)
    if (!fake) throw new TokenRefreshError(did, 'No session')
    if (fake.restoreError) throw fake.restoreError
    return {
      did: did as OAuthSession['did'],
      server: { dpopKey: { bareJwk: fake.jwk } },
      getTokenInfo: async () =>
        ({
          scope: fake.scope ?? SCOPE,
          sub: did,
          iss: 'https://pds.example',
          aud: 'https://pds.example',
        }) as Awaited<ReturnType<OAuthSession['getTokenInfo']>>,
      fetchHandler: async (path: string) => {
        const url = new URL(path, 'https://pds.example')
        expect(url.pathname).toBe('/xrpc/com.atproto.space.getDelegationToken')
        this.delegations.push({
          did,
          space: url.searchParams.get('space') ?? '',
        })
        if (fake.pds) return fake.pds()
        return json(200, { token: `delegation-${this.delegations.length}` })
      },
    } as unknown as OAuthSession
  }
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  })
}

function authorizer(
  oauth: FakeOAuth | OAuthClient,
  readers: readonly string[] | undefined,
  opts: Partial<AuthorizerOptions> = {},
): OAuthAuthorizer {
  return new OAuthAuthorizer({
    oauthClient: oauth as unknown as OAuthClient,
    getCatalog: () => [SPACE],
    getReaders: () => readers as DidString[] | undefined,
    ...opts,
  })
}

async function authorize(
  target: OAuthAuthorizer,
  excludeGrantIds: string[] = [],
): Promise<Authorization[]> {
  const responses: Authorization[] = []
  const ctx: AuthorizationContext = {
    signal: new AbortController().signal,
    respond: async (authorization) => {
      responses.push(authorization)
    },
  }
  await target.getAuthorization({ space: SPACE, excludeGrantIds }, ctx)
  return responses
}

async function grantIdFor(oauth: FakeOAuth, did: string): Promise<string> {
  return grantIdOf(await oauth.restore(did))
}

describe('getAuthorization', () => {
  // C29
  it('mints a fresh delegation with the first reader', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    const responses = await authorize(authorizer(oauth, [OWNER]))
    expect(responses).toEqual([
      {
        delegationToken: 'delegation-1',
        grantId: await grantIdFor(oauth, OWNER),
        clientAttestation: undefined,
      },
    ])
    expect(oauth.delegations).toEqual([{ did: OWNER, space: SPACE.toString() }])
  })

  // C29
  it('never reuses a delegation across requests', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    const target = authorizer(oauth, [OWNER])
    const [first] = await authorize(target)
    const [second] = await authorize(target)
    expect(first?.delegationToken).not.toBe(second?.delegationToken)
    expect(oauth.delegations).toHaveLength(2)
  })

  // C30
  it('skips an excluded reader, and tries each reader once', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    oauth.signIn(READER)
    const excluded = await grantIdFor(oauth, OWNER)
    expect(
      await authorize(authorizer(oauth, [OWNER, OWNER, READER]), [excluded]),
    ).toMatchObject([{ grantId: await grantIdFor(oauth, READER) }])
    expect(oauth.delegations.map((d) => d.did)).toEqual([READER])

    const failing = new FakeOAuth()
    failing.signIn(OWNER, { pds: () => json(400, { error: 'InvalidRequest' }) })
    await expect(
      authorize(authorizer(failing, [OWNER, OWNER])),
    ).rejects.toEqual(new JetstreamSpacesError('NoEligibleGrant'))
    expect(failing.delegations).toHaveLength(1)
  })

  // C28
  it('answers SpaceNotManaged without readers, and NoEligibleGrant with none left', async () => {
    const oauth = new FakeOAuth()
    await expect(authorize(authorizer(oauth, undefined))).rejects.toEqual(
      new JetstreamSpacesError('SpaceNotManaged'),
    )
    await expect(authorize(authorizer(oauth, []))).rejects.toEqual(
      new JetstreamSpacesError('NoEligibleGrant'),
    )
  })

  // C30
  it('treats a reader that is not a DID as a bug', async () => {
    await expect(
      authorize(authorizer(new FakeOAuth(), ['alice.example'])),
    ).rejects.toBeInstanceOf(TypeError)
  })

  // C31
  it.each([
    ['a revoked session', new TokenRevokedError(OWNER), 'NoEligibleGrant'],
    [
      'a failed refresh',
      new TokenRefreshError(OWNER, 'invalid_grant'),
      'NoEligibleGrant',
    ],
    [
      // How OAuthClient reports a network failure during a refresh.
      'an unreachable authorization server',
      FetchRequestError.from(
        new Request('https://pds.example/oauth/token'),
        new TypeError('fetch failed'),
      ),
      'Unavailable',
    ],
  ] as const)('classifies %s as %s', async (_label, restoreError, code) => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER, { restoreError })
    const errors: ReaderError[] = []
    await expect(
      authorize(
        authorizer(oauth, [OWNER], {
          onReaderError: (error) => errors.push(error),
        }),
      ),
    ).rejects.toEqual(new JetstreamSpacesError(code))
    expect(errors).toHaveLength(1)
    expect(errors[0]).toBeInstanceOf(ReaderError)
    expect(errors[0]).toMatchObject({ error: code, did: OWNER, space: SPACE })
    expect(errors[0]?.cause).toBe(restoreError)
  })

  // C32, C38
  it.each([
    ['a 500', () => json(500, { error: 'InternalServerError' }), 'Unavailable'],
    ['a 503', () => json(503, { error: 'Unavailable' }), 'Unavailable'],
    ['a 401', () => json(401, { error: 'AuthRequired' }), 'NoEligibleGrant'],
    [
      'a 403 for scope',
      () => json(403, { error: 'ScopeMissingError' }),
      'NoEligibleGrant',
    ],
    ['a 400', () => json(400, { error: 'InvalidRequest' }), 'NoEligibleGrant'],
    ['a malformed body', () => json(200, { nope: true }), 'Unavailable'],
    ['an empty token', () => json(200, { token: '' }), 'Unavailable'],
    [
      // 4097 code units, 8194 bytes in UTF-8.
      'a token over 8192 bytes',
      () => json(200, { token: 'é'.repeat(4097) }),
      'Unavailable',
    ],
    [
      'a lone-surrogate token',
      () => json(200, { token: 'jwt\ud800' }),
      'Unavailable',
    ],
    // A TypeError is how fetch reports a network failure: not a dead session.
    [
      'a network failure',
      () => Promise.reject(new TypeError('fetch failed')),
      'Unavailable',
    ],
    [
      'a session revoked mid-request',
      () => Promise.reject(new TokenRevokedError(OWNER)),
      'NoEligibleGrant',
    ],
  ] as const)(
    'classifies a PDS answering with %s as %s',
    async (_label, pds, code) => {
      const oauth = new FakeOAuth()
      oauth.signIn(OWNER, { pds })
      await expect(authorize(authorizer(oauth, [OWNER]))).rejects.toEqual(
        new JetstreamSpacesError(code),
      )
    },
  )

  // C33
  it('answers with the most actionable failure across readers', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER, { restoreError: new TokenRevokedError(OWNER) })
    oauth.signIn(READER, { pds: () => json(502, {}) })
    await expect(authorize(authorizer(oauth, [OWNER, READER]))).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
    await expect(authorize(authorizer(oauth, [READER, OWNER]))).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
    await expect(authorize(authorizer(oauth, [OWNER]))).rejects.toEqual(
      new JetstreamSpacesError('NoEligibleGrant'),
    )
  })

  // C34
  it('drops an authorization in flight when its reader signs out', async () => {
    const oauth = new FakeOAuth()
    let release!: () => void
    const held = new Promise<void>((resolve) => (release = resolve))
    oauth.signIn(OWNER, {
      pds: async () => {
        await held
        return json(200, { token: 'minted-before-sign-out' })
      },
    })
    oauth.signIn(READER)
    const target = authorizer(oauth, [OWNER, READER])
    const responses = authorize(target)
    await new Promise((resolve) => setTimeout(resolve, 10))
    target.notifySignedOut(OWNER as DidString)
    release()
    expect(await responses).toMatchObject([
      { grantId: await grantIdFor(oauth, READER) },
    ])
    // A later request tries the reader again.
    oauth.sessions.delete(READER)
    expect(await authorize(target)).toHaveLength(1)
  })

  // C35
  it('stops at once when the request is cancelled', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    const controller = new AbortController()
    controller.abort(new DOMException('deadline', 'TimeoutError'))
    await expect(
      authorizer(oauth, [OWNER]).getAuthorization(
        { space: SPACE, excludeGrantIds: [] },
        { signal: controller.signal, respond: async () => {} },
      ),
    ).rejects.toMatchObject({ name: 'TimeoutError' })
    expect(oauth.delegations).toEqual([])
  })

  it('serves the catalogue from getCatalog()', async () => {
    const target = authorizer(new FakeOAuth(), [])
    expect(
      await target.listManagedSpaces({ signal: new AbortController().signal }),
    ).toEqual([SPACE])
  })
})

describe('grant IDs', () => {
  // C36
  it('hash the DID, the RFC 7638 members of the DPoP key, and the scope', async () => {
    const oauth = new FakeOAuth()
    const jwk = { y: 'y-1', x: 'x-1', kty: 'EC', crv: 'P-256', kid: 'k' }
    oauth.signIn(OWNER, { jwk })
    const key = JSON.stringify({ crv: 'P-256', kty: 'EC', x: 'x-1', y: 'y-1' })
    const expected = createHash('sha256')
      .update(JSON.stringify([OWNER, key, SCOPE]))
      .digest('base64url')
    expect(expected).toHaveLength(43)
    expect(await grantIdFor(oauth, OWNER)).toBe(expected)
    // The other key types have their own members.
    oauth.signIn(OWNER, { jwk: { kty: 'OKP', crv: 'Ed25519', x: 'x-2' } })
    expect(await grantIdFor(oauth, OWNER)).toMatch(/^[A-Za-z0-9_-]{43}$/)
    oauth.signIn(OWNER, { jwk: { kty: 'RSA', n: 'n-3', e: 'AQAB' } })
    expect(await grantIdFor(oauth, OWNER)).toMatch(/^[A-Za-z0-9_-]{43}$/)
  })

  // C36
  it.each([
    ['of an unsupported type', { kty: 'oct', k: 'secret' }],
    ['absent', undefined],
    ['an EC key without y', { kty: 'EC', crv: 'P-256', x: 'x' }],
    ['an EC key without crv', { kty: 'EC', x: 'x', y: 'y' }],
    ['an OKP key without x', { kty: 'OKP', crv: 'Ed25519' }],
    ['an RSA key without e', { kty: 'RSA', n: 'n' }],
  ])(
    'fail the reader with Unavailable when its DPoP key is %s',
    async (_label, jwk) => {
      const oauth = new FakeOAuth()
      oauth.signIn(OWNER, { jwk })
      oauth.signIn(READER)
      const errors: ReaderError[] = []
      const onReaderError = (error: ReaderError) => errors.push(error)
      expect(
        await authorize(authorizer(oauth, [OWNER, READER], { onReaderError })),
      ).toMatchObject([{ grantId: await grantIdFor(oauth, READER) }])
      expect(errors).toHaveLength(1)
      expect(errors[0]).toBeInstanceOf(ReaderError)
      expect(errors[0]).toMatchObject({
        error: 'Unavailable',
        did: OWNER,
        space: SPACE,
      })
      expect(oauth.delegations.map((d) => d.did)).toEqual([READER])
      // Alone, the reader answers Unavailable.
      await expect(authorize(authorizer(oauth, [OWNER]))).rejects.toEqual(
        new JetstreamSpacesError('Unavailable'),
      )
    },
  )

  // C36
  it('are stable across refresh and restore, and URL-safe', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    const id = await grantIdFor(oauth, OWNER)
    expect(id).toMatch(/^[A-Za-z0-9_-]{43}$/)
    expect(await grantIdFor(oauth, OWNER)).toBe(id)
  })

  // C36
  it('change with new consent, a narrowed scope, or another user', async () => {
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    const id = await grantIdFor(oauth, OWNER)
    const { jwk } = oauth.sessions.get(OWNER) ?? {}
    oauth.signIn(OWNER) // new consent: a new DPoP key
    expect(await grantIdFor(oauth, OWNER)).not.toBe(id)
    oauth.signIn(OWNER, { jwk: jwk ?? {}, scope: 'atproto' })
    expect(await grantIdFor(oauth, OWNER)).not.toBe(id)
    oauth.signIn(READER, { jwk: jwk ?? {} })
    expect(await grantIdFor(oauth, READER)).not.toBe(id)
  })

  // C36
  it('ignore JWK members outside the RFC 7638 thumbprint', async () => {
    const oauth = new FakeOAuth()
    const jwk = dpopJwk()
    oauth.signIn(OWNER, { jwk })
    const id = await grantIdFor(oauth, OWNER)
    oauth.signIn(OWNER, { jwk: { ...jwk, kid: 'other', use: 'sig' } })
    expect(await grantIdFor(oauth, OWNER)).toBe(id)
  })

  // C36
  it('work with a real DPoP key, and refuse a session without one', async () => {
    const key = await JoseKey.generate(['ES256'])
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER, { jwk: key.bareJwk as Record<string, unknown> })
    expect(await grantIdFor(oauth, OWNER)).toMatch(/^[A-Za-z0-9_-]{43}$/)
    oauth.signIn(OWNER, { jwk: { kty: 'oct', k: 'secret' } })
    await expect(grantIdFor(oauth, OWNER)).rejects.toThrow(/DPoP key/)
    // Every thumbprint member counts.
    const { y: _, ...missingY } = key.bareJwk as Record<string, unknown>
    oauth.signIn(OWNER, { jwk: missingY })
    await expect(grantIdFor(oauth, OWNER)).rejects.toThrow(/DPoP key has no y/)
  })
})

describe('client attestations', () => {
  async function confidential() {
    const key = await JoseKey.generate(['ES256'], 'key-1')
    return new FakeOAuth(new Keyset([key]))
  }

  // C37
  it('signs a fresh attestation for the space host with the client keyset', async () => {
    const oauth = await confidential()
    oauth.signIn(OWNER)
    const target = authorizer(oauth, [OWNER])
    const [first] = await authorize(target)
    const [second] = await authorize(target)
    const attestation = first?.clientAttestation ?? ''

    const { header, payload } = parseSpaceToken(
      'clientAttestation',
      attestation,
    )
    expect(header).toMatchObject({
      typ: 'atproto-client-attestation+jwt',
      alg: 'ES256',
      kid: 'key-1',
    })
    expect(payload).toMatchObject({
      iss: CLIENT_ID,
      sub: CLIENT_ID,
      aud: `${OWNER}#atproto_pds`,
    })
    expect(payload.exp - payload.iat).toBe(60)
    await expect(
      oauth.keyset?.verifyJwt(attestation as never),
    ).resolves.toBeDefined()

    const next = parseSpaceToken(
      'clientAttestation',
      second?.clientAttestation ?? '',
    )
    expect(next.payload.jti).not.toBe(payload.jti)
  })

  // C37
  it('omits the attestation when disabled, and uses a custom provider when given', async () => {
    const oauth = await confidential()
    oauth.signIn(OWNER)
    const [none] = await authorize(
      authorizer(oauth, [OWNER], { clientAttestation: false }),
    )
    expect(none?.clientAttestation).toBeUndefined()

    const audiences: string[] = []
    const [custom] = await authorize(
      authorizer(oauth, [OWNER], {
        clientAttestation: async (aud) => {
          audiences.push(aud)
          return 'custom-attestation'
        },
      }),
    )
    expect(custom?.clientAttestation).toBe('custom-attestation')
    expect(audiences).toEqual([`${OWNER}#atproto_pds`])
  })

  // C37
  it('requires a keyset for a private_key_jwt client', () => {
    const oauth = new FakeOAuth()
    const confidentialWithoutKeys = {
      ...oauth,
      restore: oauth.restore.bind(oauth),
      clientMetadata: {
        ...oauth.clientMetadata,
        token_endpoint_auth_method: 'private_key_jwt',
      },
    } as unknown as OAuthClient
    expect(() => authorizer(confidentialWithoutKeys, [OWNER])).toThrow(
      /without keys/,
    )
  })
})

describe('JetstreamSpacesController.start', () => {
  let daemon: Daemon | undefined
  let controller: JetstreamSpacesController | undefined

  afterEach(async () => {
    await controller?.close()
    await daemon?.close()
  })

  // C29, C30
  it('serves the catalogue and authorizations over the control connection', async () => {
    daemon = await Daemon.start()
    const oauth = new FakeOAuth()
    oauth.signIn(OWNER)
    oauth.signIn(OTHER)
    controller = await JetstreamSpacesController.start({
      service: daemon.url,
      brokerSecret: BROKER_SECRET,
      oauthClient: oauth as unknown as OAuthClient,
      getCatalog: () => [SPACE],
      getReaders: () => [OWNER, OTHER] as DidString[],
    })
    const connection = await daemon.nextConnection()

    expect(await connection.request('listManagedSpaces')).toMatchObject({
      result: { spaces: [SPACE.toString()] },
    })
    const owner = await grantIdFor(oauth, OWNER)
    expect(
      await connection.request('getAuthorization', {
        space: SPACE.toString(),
        excludeGrantIds: ['previously-tried'],
      }),
    ).toEqual({
      id: '2',
      result: {
        space: SPACE.toString(),
        delegationToken: 'delegation-1',
        grantId: owner,
      },
    })
    expect(
      await connection.request('getAuthorization', {
        space: SPACE.toString(),
        excludeGrantIds: [owner],
      }),
    ).toMatchObject({
      id: '3',
      result: { grantId: await grantIdFor(oauth, OTHER) },
    })
  })

  // C28, C30
  it('hands getReaders the parsed space; answers its refusals; treats a reader that is not a DID as a bug', async () => {
    daemon = await Daemon.start()
    const received: SpaceRef[] = []
    const errors: Error[] = []
    controller = await JetstreamSpacesController.start({
      service: daemon.url,
      brokerSecret: BROKER_SECRET,
      oauthClient: new FakeOAuth() as unknown as OAuthClient,
      getCatalog: () => [SPACE],
      getReaders: (space) => {
        received.push(space)
        if (space.skey === 'one') return ['alice.example' as DidString]
        if (space.skey === 'two') return []
        return undefined
      },
      onError: (error) => errors.push(error),
    })
    const connection = await daemon.nextConnection()
    const spaceOf = (skey: string) =>
      `at://${OWNER}/space/com.example.board/${skey}`
    expect(
      await connection.request('getAuthorization', { space: spaceOf('one') }),
    ).toEqual({ id: '1', error: 'InternalServerError' })
    expect(errors).toEqual([expect.any(TypeError)])
    expect(
      await connection.request('getAuthorization', { space: spaceOf('two') }),
    ).toEqual({ id: '2', error: 'NoEligibleGrant' })
    expect(
      await connection.request('getAuthorization', { space: spaceOf('three') }),
    ).toEqual({ id: '3', error: 'SpaceNotManaged' })
    expect(received.map((space) => space instanceof SpaceRef)).toEqual([
      true,
      true,
      true,
    ])
    expect(received.map(String)).toEqual(['one', 'two', 'three'].map(spaceOf))
    expect(received[0]?.spaceDid).toBe(OWNER)
    expect(errors).toHaveLength(1)
  })

  // C37
  it('rejects when the OAuth client cannot attest', async () => {
    const oauth = new FakeOAuth()
    await expect(
      JetstreamSpacesController.start({
        service: 'http://127.0.0.1:3002',
        brokerSecret: BROKER_SECRET,
        oauthClient: {
          ...oauth,
          restore: oauth.restore.bind(oauth),
          clientMetadata: {
            ...oauth.clientMetadata,
            token_endpoint_auth_method: 'private_key_jwt',
          },
        } as unknown as OAuthClient,
        getCatalog: () => [],
        getReaders: () => undefined,
      }),
    ).rejects.toThrow(/without keys/)
  })
})
