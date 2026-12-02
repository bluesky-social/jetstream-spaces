import { SpaceRef, type SpaceRefString } from '@atproto/syntax'
import { createHash } from 'node:crypto'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import {
  CATALOGUE_IDLE_MS,
  CataloguePager,
  catalogueRevision,
} from '../src/catalogue.js'
import { JetstreamSpacesError } from '../src/errors.js'
import { Daemon, type DaemonConnection, type Reply } from './fixtures/daemon.js'
import {
  BOARD_A,
  BOARD_B,
  BOARD_C,
  type Harness,
  startHarness,
  staticProvider,
} from './fixtures/harness.js'

let daemon: Daemon
let harness: Harness | undefined

beforeEach(async () => {
  daemon = await Daemon.start()
})

afterEach(async () => {
  await harness?.stop()
  harness = undefined
  await daemon.close()
})

function boards(count: number): SpaceRefString[] {
  return Array.from(
    { length: count },
    (_, i): SpaceRefString =>
      `at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/b${String(i).padStart(4, '0')}`,
  )
}

type Page = { spaces: string[]; revision: string; cursor?: string }

function page(reply: Reply): Page {
  if (!('result' in reply))
    throw new Error(`expected a result, got ${reply.error}`)
  return reply.result as Page
}

async function connect(spaces: Iterable<string>): Promise<DaemonConnection> {
  harness = startHarness(daemon, staticProvider(spaces))
  return daemon.nextConnection()
}

describe('listManagedSpaces', () => {
  // C22
  it('pages one snapshot under one revision, 100 entries by default', async () => {
    const all = boards(250)
    const connection = await connect([...all].reverse())
    const first = page(await connection.request('listManagedSpaces'))
    const second = page(
      await connection.request('listManagedSpaces', { cursor: first.cursor }),
    )
    const third = page(
      await connection.request('listManagedSpaces', { cursor: second.cursor }),
    )
    expect([first, second, third].map((p) => p.spaces.length)).toEqual([
      100, 100, 50,
    ])
    expect(new Set([first, second, third].map((p) => p.revision)).size).toBe(1)
    expect(third.cursor).toBeUndefined()
    expect([...first.spaces, ...second.spaces, ...third.spaces]).toEqual(all)
  })

  // C22
  it('honors limit, from 1 through 1000', async () => {
    const connection = await connect(boards(1001))
    expect(
      page(await connection.request('listManagedSpaces', { limit: 1 })).spaces,
    ).toHaveLength(1)
    const big = page(
      await connection.request('listManagedSpaces', { limit: 1000 }),
    )
    expect(big.spaces).toHaveLength(1000)
    expect(big.cursor).toBeDefined()
  })

  // C25
  it.each([
    ['an unknown cursor', { cursor: 'opaque-page-2' }],
    ['an empty cursor', { cursor: '' }],
  ])('answers InvalidRequest for %s', async (_label, params) => {
    const connection = await connect(boards(3))
    expect(await connection.request('listManagedSpaces', params)).toEqual({
      id: '1',
      error: 'InvalidRequest',
    })
  })

  // C25
  it.each(['x', '', '-1', '01', '1.5', '3', '99'])(
    'answers InvalidRequest for a current-snapshot cursor with offset %j',
    async (offset) => {
      const connection = await connect(boards(3))
      const first = page(
        await connection.request('listManagedSpaces', { limit: 1 }),
      )
      const id = first.cursor!.slice(0, first.cursor!.lastIndexOf('.'))
      expect(
        await connection.request('listManagedSpaces', {
          cursor: `${id}.${offset}`,
        }),
      ).toEqual({ id: '2', error: 'InvalidRequest' })
    },
  )

  // C23
  it('sorts provider entries, objects or strings', async () => {
    const connection = await connect([
      BOARD_C,
      BOARD_A,
      SpaceRef.parse(BOARD_B) as never,
    ])
    expect(page(await connection.request('listManagedSpaces')).spaces).toEqual([
      BOARD_A,
      BOARD_B,
      BOARD_C,
    ])
  })

  // C27
  it('answers InternalServerError to a catalogue listing a space twice', async () => {
    harness = startHarness(daemon, staticProvider([BOARD_A, BOARD_B, BOARD_A]))
    const connection = await daemon.nextConnection()
    expect(await connection.request('listManagedSpaces')).toEqual({
      id: '1',
      error: 'InternalServerError',
    })
    expect(harness.errors[0]?.message).toMatch(/twice/)
  })

  // C24
  it("names the membership with the Go client's revision", async () => {
    const connection = await connect([BOARD_C, BOARD_B, BOARD_A])
    const expected = createHash('sha256')
      .update(`\0${BOARD_A}\0${BOARD_B}\0${BOARD_C}`)
      .digest('hex')
    expect(page(await connection.request('listManagedSpaces')).revision).toBe(
      expected,
    )
    await expect(catalogueRevision([])).resolves.toBe(
      createHash('sha256').digest('hex'),
    )
  })

  // C22, C24
  it('reads the catalogue once per traversal; equal memberships share a revision, not cursors', async () => {
    let reads = 0
    harness = startHarness(daemon, {
      listManagedSpaces: () => {
        reads++
        return boards(5)
      },
      getAuthorization: async () => {},
    })
    const connection = await daemon.nextConnection()
    const first = page(
      await connection.request('listManagedSpaces', { limit: 2 }),
    )
    const rest = page(
      await connection.request('listManagedSpaces', {
        limit: 3,
        cursor: first.cursor,
      }),
    )
    expect(rest.cursor).toBeUndefined()
    expect(reads).toBe(1)
    const again = page(
      await connection.request('listManagedSpaces', { limit: 2 }),
    )
    expect(reads).toBe(2)
    expect(again.revision).toBe(first.revision)
    expect(again.cursor).not.toBe(first.cursor)
  })

  // C25
  it('retires cursors when the traversal completes', async () => {
    const connection = await connect(boards(3))
    const first = page(
      await connection.request('listManagedSpaces', { limit: 2 }),
    )
    page(
      await connection.request('listManagedSpaces', { cursor: first.cursor }),
    )
    expect(
      await connection.request('listManagedSpaces', { cursor: first.cursor }),
    ).toMatchObject({ error: 'InvalidRequest' })
  })

  // C25
  it('retires cursors when a new traversal starts', async () => {
    const connection = await connect(boards(3))
    const stale = page(
      await connection.request('listManagedSpaces', { limit: 1 }),
    )
    const fresh = page(
      await connection.request('listManagedSpaces', { limit: 1 }),
    )
    expect(
      await connection.request('listManagedSpaces', { cursor: stale.cursor }),
    ).toMatchObject({ error: 'InvalidRequest' })
    expect(
      page(
        await connection.request('listManagedSpaces', { cursor: fresh.cursor }),
      ).revision,
    ).toBe(fresh.revision)
  })

  // C25
  it('retires cursors when the connection closes', async () => {
    const first = await connect(boards(3))
    const stale = page(await first.request('listManagedSpaces', { limit: 1 }))
    await first.close(1001)
    const second = await daemon.nextConnection()
    expect(
      await second.request('listManagedSpaces', { cursor: stale.cursor }),
    ).toMatchObject({ error: 'InvalidRequest' })
  })

  // C27
  it('answers InternalServerError when the provider lists an invalid reference', async () => {
    harness = startHarness(
      daemon,
      staticProvider([
        BOARD_A,
        'at://alice.example/space/com.example.board/one',
      ]),
    )
    const connection = await daemon.nextConnection()
    expect(await connection.request('listManagedSpaces')).toEqual({
      id: '1',
      error: 'InternalServerError',
    })
    expect(harness.errors).toEqual([expect.any(TypeError)])
  })

  // C22
  it('serves every page of a traversal from its one read, even when the catalogue changes', async () => {
    let reads = 0
    harness = startHarness(daemon, {
      listManagedSpaces: () => (++reads === 1 ? boards(3) : boards(5)),
      getAuthorization: async () => {},
    })
    const connection = await daemon.nextConnection()
    const first = page(
      await connection.request('listManagedSpaces', { limit: 2 }),
    )
    const rest = page(
      await connection.request('listManagedSpaces', { cursor: first.cursor }),
    )
    expect(reads).toBe(1)
    expect([...first.spaces, ...rest.spaces]).toEqual(boards(3))
    expect(rest.revision).toBe(first.revision)
    expect(rest.cursor).toBeUndefined()
    const next = page(await connection.request('listManagedSpaces'))
    expect(reads).toBe(2)
    expect(next.spaces).toEqual(boards(5))
    expect(next.revision).not.toBe(first.revision)
  })

  // C26
  it('answers Unavailable over the connection to a page requested while another is prepared', async () => {
    let finish!: () => void
    const gate = new Promise<void>((resolve) => (finish = resolve))
    harness = startHarness(daemon, {
      listManagedSpaces: async () => {
        await gate
        return boards(2)
      },
      getAuthorization: async () => {},
    })
    const connection = await daemon.nextConnection()
    const preparing = connection.request('listManagedSpaces', { limit: 1 })
    expect(await connection.request('listManagedSpaces', { limit: 1 })).toEqual(
      { id: '2', error: 'Unavailable' },
    )
    finish()
    const first = page(await preparing)
    expect(first.spaces).toEqual(boards(2).slice(0, 1))
    // The traversal the first request started is intact.
    expect(
      page(
        await connection.request('listManagedSpaces', { cursor: first.cursor }),
      ).spaces,
    ).toEqual(boards(2).slice(1))
  })

  // C26
  it('answers Unavailable to a traversal whose read the deadline cancelled, keeping nothing', async () => {
    let reads = 0
    harness = startHarness(
      daemon,
      {
        listManagedSpaces: async ({ signal }) => {
          if (++reads === 2) {
            await new Promise((resolve) =>
              signal.addEventListener('abort', resolve),
            )
          }
          return boards(3)
        },
        getAuthorization: async () => {},
      },
      { requestTimeoutMs: 100 },
    )
    const connection = await daemon.nextConnection()
    const stale = page(
      await connection.request('listManagedSpaces', { limit: 1 }),
    )
    expect(await connection.request('listManagedSpaces', { limit: 1 })).toEqual(
      { id: '2', error: 'Unavailable' },
    )
    // The cancelled traversal released the one before it, and kept nothing.
    // (Until its preparation winds down, an overlapping request is answered
    // Unavailable: asked again until then.)
    let reply: Reply
    for (let attempt = 0; ; attempt++) {
      reply = await connection.request('listManagedSpaces', {
        cursor: stale.cursor,
      })
      if (!('error' in reply) || reply.error !== 'Unavailable') break
      expect(attempt).toBeLessThan(100)
    }
    expect(reply).toMatchObject({ error: 'InvalidRequest' })
    expect(
      page(await connection.request('listManagedSpaces', { limit: 1 })).spaces,
    ).toEqual(boards(3).slice(0, 1))
    expect(reads).toBe(3)
  })

  // C23
  it('accepts async iterables from the provider', async () => {
    harness = startHarness(daemon, {
      async *listManagedSpaces() {
        yield BOARD_B
        yield BOARD_A
      },
      getAuthorization: async () => {},
    })
    const connection = await daemon.nextConnection()
    expect(page(await connection.request('listManagedSpaces')).spaces).toEqual([
      BOARD_A,
      BOARD_B,
    ])
  })
})

describe('CataloguePager', () => {
  const live = () => new AbortController().signal

  afterEach(() => {
    vi.useRealTimers()
  })

  // C25
  it('releases an idle snapshot after one minute without page requests', async () => {
    vi.useFakeTimers()
    const pager = new CataloguePager()
    const load = async () => boards(3)
    const first = await pager.page({ limit: 1 }, load, live())
    vi.advanceTimersByTime(CATALOGUE_IDLE_MS - 1)
    const second = await pager.page(
      { limit: 1, cursor: first.result.cursor },
      load,
      live(),
    )
    vi.advanceTimersByTime(CATALOGUE_IDLE_MS - 1)
    // A rejected request does not renew the expiry; each valid page did.
    await expect(
      pager.page({ cursor: 'garbage' }, load, live()),
    ).rejects.toEqual(new JetstreamSpacesError('InvalidRequest'))
    await expect(
      pager.page({ limit: 1, cursor: second.result.cursor }, load, live()),
    ).resolves.toMatchObject({ result: { spaces: [boards(3)[2]] } })

    const restarted = await pager.page({ limit: 1 }, load, live())
    vi.advanceTimersByTime(CATALOGUE_IDLE_MS)
    await expect(
      pager.page({ limit: 1, cursor: restarted.result.cursor }, load, live()),
    ).rejects.toEqual(new JetstreamSpacesError('InvalidRequest'))
  })

  // C26
  it('answers Unavailable to a page requested while another is prepared', async () => {
    const pager = new CataloguePager()
    let finish!: (spaces: SpaceRefString[]) => void
    const slow = pager.page(
      { limit: 1 },
      () => new Promise((resolve) => (finish = resolve)),
      live(),
    )
    await expect(pager.page({}, async () => [], live())).rejects.toEqual(
      new JetstreamSpacesError('Unavailable'),
    )
    finish(boards(2))
    const first = await slow
    await expect(
      pager.page({ cursor: first.result.cursor }, async () => [], live()),
    ).resolves.toMatchObject({ result: { spaces: [boards(2)[1]] } })
  })

  // C26
  it('keeps no traversal for a read cancelled by the deadline or a disconnect', async () => {
    const pager = new CataloguePager()
    const controller = new AbortController()
    const page = pager.page(
      { limit: 1 },
      async () => {
        controller.abort()
        return boards(3)
      },
      controller.signal,
    )
    await expect(page).rejects.toEqual(new JetstreamSpacesError('Unavailable'))
    // Nothing to resume: a fresh traversal starts cleanly.
    await expect(
      pager.page({ limit: 1 }, async () => boards(3), live()),
    ).resolves.toMatchObject({ result: { spaces: [boards(3)[0]] } })
  })

  // C25
  it('retires a snapshot whose page failed to send, unless it served another since', async () => {
    const pager = new CataloguePager()
    const load = async () => boards(3)
    const first = await pager.page({ limit: 1 }, load, live())
    first.writeFailed()
    await expect(
      pager.page({ cursor: first.result.cursor }, load, live()),
    ).rejects.toEqual(new JetstreamSpacesError('InvalidRequest'))

    const again = await pager.page({ limit: 1 }, load, live())
    const next = await pager.page(
      { limit: 1, cursor: again.result.cursor },
      load,
      live(),
    )
    // The first page's write failed after the second page went out.
    again.writeFailed()
    await expect(
      pager.page({ cursor: next.result.cursor }, load, live()),
    ).resolves.toMatchObject({ result: { spaces: [boards(3)[2]] } })
  })

  // C25
  it('does not let an older failed write retire a replacement traversal', async () => {
    const pager = new CataloguePager()
    const load = async () => boards(2)
    const old = await pager.page({ limit: 1 }, load, live())
    const replacement = await pager.page({ limit: 1 }, load, live())
    old.writeFailed()
    await expect(
      pager.page({ cursor: replacement.result.cursor }, load, live()),
    ).resolves.toMatchObject({ result: { spaces: [boards(2)[1]] } })
  })
})
