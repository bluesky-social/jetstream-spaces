import { execFile, execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { promisify } from 'node:util'
import { afterAll, describe, expect, it } from 'vitest'
import { JetstreamSpacesError } from '../src/errors.js'
import type { JetstreamSpacesProvider } from '../src/provider.js'
import { JetstreamSpacesController } from '../src/controller.js'
import { BOARD_A, BOARD_B } from './fixtures/harness.js'

function hasGo(): boolean {
  try {
    execFileSync('go', ['version'], { stdio: 'ignore' })
    return true
  } catch {
    return false
  }
}

// Builds testdata/daemon.go, which serves /app with the daemon's own wire
// peer (internal/appwire) and validates authorizations with the daemon's
// authorization source (jetstreamspaces.NewAuthorizationSource).
describe.skipIf(!hasGo())('Go interop', () => {
  const cleanup: (() => Promise<unknown>)[] = []
  afterAll(async () => {
    for (const step of cleanup.reverse()) await step()
  })

  // C44
  it(
    'pages, authorizes, refuses, and hints through the production Go peer',
    { timeout: 180_000 },
    async () => {
      const temporary = await mkdtemp(
        join(tmpdir(), 'jetstream-spaces-interop-'),
      )
      cleanup.push(() => rm(temporary, { recursive: true, force: true }))
      const binary = join(temporary, 'daemon')
      await promisify(execFile)(
        'go',
        ['build', '-o', binary, './testdata/daemon.go'],
        { cwd: new URL('..', import.meta.url).pathname },
      )

      const daemon = spawn(binary, { stdio: ['ignore', 'pipe', 'pipe'] })
      let diagnostics = ''
      daemon.stderr.setEncoding('utf8').on('data', (chunk: string) => {
        diagnostics += chunk
      })
      cleanup.push(async () => {
        if (daemon.exitCode === null) {
          daemon.kill('SIGTERM')
          await once(daemon, 'exit')
        }
        expect(diagnostics).toBe('')
      })
      const lines = createInterface({ input: daemon.stdout })[
        Symbol.asyncIterator
      ]()
      const next = async (kind: string): Promise<Record<string, any>> => {
        const line = await lines.next()
        expect(line.done, 'Go daemon exited unexpectedly').toBe(false)
        const message = JSON.parse(line.value as string) as Record<string, any>
        expect(message['kind'], JSON.stringify(message)).toBe(kind)
        return message
      }

      const { root } = await next('listening')
      let serial = 0
      const provider: JetstreamSpacesProvider = {
        listManagedSpaces: () => [BOARD_B, BOARD_A],
        getAuthorization: async ({ space, excludeGrantIds }, { respond }) => {
          if (space.toString() !== BOARD_A) {
            throw new JetstreamSpacesError('SpaceNotManaged')
          }
          expect(excludeGrantIds).toEqual(['old'])
          serial++
          await respond({
            delegationToken: `fresh-${serial}`,
            grantId: 'current',
            clientAttestation: `attestation-${serial}`,
          })
        },
      }
      const controller = await JetstreamSpacesController.startWithProvider(
        { service: root as string, brokerSecret: 'interop-secret' },
        provider,
      )
      cleanup.push(() => controller.close())

      const ready = await next('ready')
      expect(ready['first'].spaces).toEqual([BOARD_A])
      expect(ready['last'].spaces).toEqual([BOARD_B])
      expect(ready['first'].revision).toBe(ready['last'].revision)
      expect(ready['last'].cursor).toBeUndefined()
      expect(ready['proofs']).toEqual([
        {
          Space: BOARD_A,
          DelegationToken: 'fresh-1',
          ClientAttestation: 'attestation-1',
          GrantID: 'current',
        },
        {
          Space: BOARD_A,
          DelegationToken: 'fresh-2',
          ClientAttestation: 'attestation-2',
          GrantID: 'current',
        },
      ])
      expect(ready['refusal']).toBe('spaceNotManaged')
      expect(ready['unknown']).toBe('MethodNotFound')

      await controller.notifySpaceAvailable(BOARD_A)
      expect((await next('hint'))['space']).toBe(BOARD_A)
    },
  )
})
