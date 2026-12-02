import {
  type ControllerOptions,
  JetstreamSpacesController,
} from '../../src/controller.js'
import type { JetstreamSpacesProvider } from '../../src/provider.js'
import { websocketTransport } from '../../src/transport.js'
import { BROKER_SECRET, type Daemon } from './daemon.js'

export const BOARD_A =
  'at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/one'
export const BOARD_B =
  'at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/two'
export const BOARD_C =
  'at://did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/space/com.example.board/self'

export interface Harness {
  /** Settles with start()'s outcome. */
  ready: Promise<JetstreamSpacesController>
  /** What onError received. */
  errors: Error[]
  stop(): Promise<void>
}

/** Starts a controller against `daemon`, with ws-client retries capped at 50ms. */
export function startHarness(
  daemon: Daemon,
  provider: JetstreamSpacesProvider,
  opts: Partial<ControllerOptions> = {},
): Harness {
  const closer = new AbortController()
  const errors: Error[] = []
  const ready = JetstreamSpacesController.startWithProvider(
    {
      service: daemon.url,
      brokerSecret: BROKER_SECRET,
      transport: websocketTransport({ maxReconnectSeconds: 0.05 }),
      onError: (error) => errors.push(error),
      signal: closer.signal,
      ...opts,
    },
    provider,
  )
  // Tests that expect a rejection await it themselves.
  ready.catch(() => {})
  return {
    ready,
    errors,
    stop: async () => {
      closer.abort()
      const controller = await ready.catch(() => undefined)
      await controller?.close()
    },
  }
}

export function staticProvider(
  spaces: Iterable<string> = [],
  getAuthorization: JetstreamSpacesProvider['getAuthorization'] = async () => {
    throw new Error('getAuthorization not expected')
  },
): JetstreamSpacesProvider {
  return {
    listManagedSpaces: () => [...spaces] as never,
    getAuthorization,
  }
}

export async function waitFor(
  condition: () => boolean,
  timeoutMs = 5_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!condition()) {
    if (Date.now() > deadline)
      throw new Error('timed out waiting for condition')
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}
