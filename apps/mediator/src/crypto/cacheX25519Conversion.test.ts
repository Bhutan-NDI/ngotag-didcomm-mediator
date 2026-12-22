import { generateKeyPairSync } from 'node:crypto'
import { convertPublicKeyToX25519, Kms, TypedArrayEncoder } from '@credo-ts/core'
import { describe, expect, test } from 'vitest'

import { cacheX25519Conversion } from './cacheX25519Conversion.js'

const ed25519 = () => {
  const { x } = generateKeyPairSync('ed25519').publicKey.export({ format: 'jwk' })
  return Kms.PublicJwk.fromPublicKey({
    kty: 'OKP',
    crv: 'Ed25519',
    publicKey: TypedArrayEncoder.fromBase64(x as string),
  })
}

describe('cacheX25519Conversion', () => {
  cacheX25519Conversion(3)

  test('gives the same X25519 key as the conversion itself, first time and from the cache', () => {
    for (let i = 0; i < 20; i++) {
      const key = ed25519()
      const expected = TypedArrayEncoder.toBase64URL(convertPublicKeyToX25519(key.publicKey.publicKey))
      const first = key.convertTo(Kms.X25519PublicJwk).toJson()
      const second = key.convertTo(Kms.X25519PublicJwk).toJson()
      expect(first).toEqual({ kty: 'OKP', crv: 'X25519', x: expected })
      expect(second).toEqual(first)
    }
  })

  test('hands each caller its own copy', () => {
    const { x } = generateKeyPairSync('ed25519').publicKey.export({ format: 'jwk' })
    const jwk = Kms.Ed25519PublicJwk.fromPublicKey(TypedArrayEncoder.fromBase64(x as string))
    const first = jwk.toX25519PublicJwk()
    const original = first.x
    ;(first as { x: string }).x = 'changed'
    expect(jwk.toX25519PublicJwk().x).toBe(original)
  })

  test('stays correct for keys evicted from the cache', () => {
    const keys = Array.from({ length: 8 }, ed25519)
    const expected = keys.map((key) => TypedArrayEncoder.toBase64URL(convertPublicKeyToX25519(key.publicKey.publicKey)))
    for (let round = 0; round < 3; round++) {
      keys.forEach((key, i) => {
        expect(key.convertTo(Kms.X25519PublicJwk).toJson().x).toBe(expected[i])
      })
    }
  })

  test('installs once', () => {
    const patched = Kms.Ed25519PublicJwk.prototype.toX25519PublicJwk
    cacheX25519Conversion()
    expect(Kms.Ed25519PublicJwk.prototype.toX25519PublicJwk).toBe(patched)
  })
})
