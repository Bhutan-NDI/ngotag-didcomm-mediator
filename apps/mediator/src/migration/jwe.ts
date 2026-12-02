import { verkeyToDidKey } from '@credo-ts/core'

/**
 * Returns the recipient keys (base58 verkeys) of a DIDComm v1 packed message, read from the `kid` of each
 * entry in the protected header's `recipients`. Throws when the message is not a packed DIDComm v1 message.
 */
export function recipientKeysOfPackedMessage(message: unknown): string[] {
  const protectedHeader = (message as { protected?: unknown } | undefined)?.protected
  if (typeof protectedHeader !== 'string' || protectedHeader.length === 0) {
    throw new Error('Message has no protected header')
  }

  let header: unknown
  try {
    header = JSON.parse(Buffer.from(protectedHeader, 'base64url').toString('utf8'))
  } catch {
    throw new Error('Protected header is not base64url-encoded JSON')
  }

  const recipients = (header as { recipients?: unknown }).recipients
  if (!Array.isArray(recipients) || recipients.length === 0) {
    throw new Error('Protected header lists no recipients')
  }

  const keys = recipients.map((recipient) => (recipient as { header?: { kid?: unknown } })?.header?.kid)
  if (keys.some((key) => typeof key !== 'string' || key.length === 0)) {
    throw new Error('A recipient in the protected header has no kid')
  }

  return [...new Set(keys as string[])]
}

/**
 * The recipient DIDs to queue a migrated message under. Mediator A stored a queued message with its connection
 * only, so the DIDs are rebuilt from the message itself: the recipient keys that belong to the connection's
 * mediation, as `did:key`. When none of them does any more (the phone removed the key since), all recipient
 * keys are used: the message is still delivered by connection, as it would have been by mediator A.
 */
export function recipientDidsForQueuedMessage(messageKeys: string[], mediationKeys: ReadonlySet<string>): string[] {
  const routed = messageKeys.filter((key) => mediationKeys.has(key))
  return (routed.length > 0 ? routed : messageKeys).map((key) => verkeyToDidKey(key))
}
