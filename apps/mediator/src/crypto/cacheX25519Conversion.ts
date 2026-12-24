import { Kms } from '@credo-ts/core'

/** Distinct Ed25519 keys remembered; at about 200 bytes each this stays well under 1 MB. */
export const X25519_CONVERSION_CACHE_SIZE = 4_096

const installed = Symbol.for('ngotag.mediator.cacheX25519Conversion')

type X25519Jwk = ReturnType<Kms.Ed25519PublicJwk['toX25519PublicJwk']>

/**
 * Credo converts an Ed25519 public key to X25519 (`Ed25519PublicJwk.toX25519PublicJwk`, pure JavaScript curve
 * arithmetic) every time it packs or unpacks a DIDComm v1 message: for the recipient and the sender key on every
 * pack, and for its own keys when it resolves which of them a message is for. The result depends only on the public
 * key bytes, yet it is computed again each time. Profiled locally (300 live deliveries), it was the largest CPU cost
 * in the mediator, about 2 ms per delivered message, on the path of every forward and every push.
 *
 * This remembers the conversion for the most recently used keys (public keys only, no secret material). Each call
 * returns a fresh copy, so a caller that changes the object it gets cannot change what later callers receive.
 *
 * Patches Credo's class once per process. Re-check on a Credo upgrade that `toX25519PublicJwk` is still the only
 * conversion path (`PublicJwk.convertTo` calls it) and still returns a plain JWK object.
 */
export function cacheX25519Conversion(maxEntries = X25519_CONVERSION_CACHE_SIZE): void {
  const prototype = Kms.Ed25519PublicJwk.prototype as Kms.Ed25519PublicJwk & { [installed]?: true }
  if (prototype[installed]) return

  const convert = prototype.toX25519PublicJwk
  const cache = new Map<string, X25519Jwk>()

  prototype.toX25519PublicJwk = function cachedToX25519PublicJwk(this: Kms.Ed25519PublicJwk): X25519Jwk {
    // `x` is the base64url public key of an OKP JWK: the whole input of the conversion.
    const key = this.jwk.x
    let converted = cache.get(key)
    if (converted) {
      // Most recently used last, so the oldest entry is the first to go.
      cache.delete(key)
    } else {
      converted = convert.call(this)
    }
    cache.set(key, converted)
    if (cache.size > maxEntries) {
      const oldest = cache.keys().next().value
      if (oldest !== undefined) cache.delete(oldest)
    }
    return { ...converted }
  }
  prototype[installed] = true
}
