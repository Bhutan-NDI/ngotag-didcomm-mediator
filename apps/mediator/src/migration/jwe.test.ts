import { verkeyToDidKey } from '@credo-ts/core'
import { describe, expect, it } from 'vitest'
import { recipientDidsForQueuedMessage, recipientKeysOfPackedMessage } from './jwe.js'
import { packedMessageFor, randomVerkey } from './testUtils.js'

describe('recipientKeysOfPackedMessage', () => {
  it('reads every recipient key from the protected header, once each', () => {
    const [a, b] = [randomVerkey(), randomVerkey()]
    expect(recipientKeysOfPackedMessage(packedMessageFor([a, b, a]))).toEqual([a, b])
  })

  it.each([
    ['no protected header', { ciphertext: 'x' }],
    ['a header that is not JSON', { protected: Buffer.from('not json').toString('base64url') }],
    ['no recipients', { protected: Buffer.from(JSON.stringify({ recipients: [] })).toString('base64url') }],
    [
      'a recipient without kid',
      { protected: Buffer.from(JSON.stringify({ recipients: [{ header: {} }] })).toString('base64url') },
    ],
  ])('refuses a message with %s', (_, message) => {
    expect(() => recipientKeysOfPackedMessage(message)).toThrow()
  })
})

describe('recipientDidsForQueuedMessage', () => {
  it('keeps only the keys that belong to the mediation', () => {
    const [routed, other] = [randomVerkey(), randomVerkey()]
    expect(recipientDidsForQueuedMessage([other, routed], new Set([routed]))).toEqual([verkeyToDidKey(routed)])
  })

  it('falls back to every key when none belongs to the mediation any more', () => {
    const [a, b] = [randomVerkey(), randomVerkey()]
    expect(recipientDidsForQueuedMessage([a, b], new Set())).toEqual([verkeyToDidKey(a), verkeyToDidKey(b)])
  })
})
