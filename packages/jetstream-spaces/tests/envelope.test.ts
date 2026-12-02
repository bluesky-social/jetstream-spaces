import { describe, expect, it } from 'vitest'
import { decodeEnvelope } from '../src/envelope.js'

describe('decodeEnvelope', () => {
  it('decodes requests, results, and errors', () => {
    expect(
      decodeEnvelope(
        '{"id":"1","method":"listManagedSpaces","params":{"limit":2}}',
      ),
    ).toEqual({
      type: 'request',
      id: 1n,
      method: 'listManagedSpaces',
      params: { limit: 2 },
    })
    expect(decodeEnvelope('{"id":"2","result":{}}')).toEqual({
      type: 'result',
      id: 2n,
      result: {},
    })
    expect(decodeEnvelope('{"id":"3","error":"NoEligibleGrant"}')).toEqual({
      type: 'error',
      id: 3n,
      error: 'NoEligibleGrant',
    })
  })

  // C16
  it('reads IDs as bigint across the whole uint64 range', () => {
    expect(
      decodeEnvelope('{"id":"18446744073709551615","result":{}}'),
    ).toMatchObject({ id: 18446744073709551615n })
    expect(
      decodeEnvelope('{"id":"9007199254740993","result":{}}'),
    ).toMatchObject({ id: 9007199254740993n })
  })
})
