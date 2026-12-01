import { randomBytes } from 'node:crypto'
import { TypedArrayEncoder } from '@credo-ts/core'

/** A random Ed25519-sized public key as a base58 verkey. */
export function randomVerkey() {
  return TypedArrayEncoder.toBase58(randomBytes(32))
}

/** A DIDComm v1 packed message addressed to the given verkeys. Only the header is real; the rest is filler. */
export function packedMessageFor(verkeys: string[]) {
  const header = {
    enc: 'xchacha20poly1305_ietf',
    typ: 'JWM/1.0',
    alg: 'Anoncrypt',
    recipients: verkeys.map((kid) => ({ encrypted_key: 'ZW5j', header: { kid } })),
  }
  return {
    protected: Buffer.from(JSON.stringify(header)).toString('base64url'),
    iv: 'aXY',
    ciphertext: 'Y2lwaGVy',
    tag: 'dGFn',
  }
}
