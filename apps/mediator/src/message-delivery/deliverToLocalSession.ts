import type { Logger } from '@credo-ts/core'
import { type DidCommMessagePickupApi, DidCommMessagePickupSessionRole } from '@credo-ts/didcomm'

/**
 * Delivers a connection's queued messages to its live session on this instance. Resolves false when there is no such
 * session or the delivery failed, so the caller can route or notify instead.
 *
 * The claims of a delivery that could not be sent are given back by then (see releaseClaimsOfFailedDelivery).
 */
export async function deliverToLocalSession({
  messagePickup,
  logger,
  connectionId,
}: {
  messagePickup: Pick<DidCommMessagePickupApi, 'getLiveModeSession' | 'deliverMessagesFromQueue'>
  logger: Logger
  connectionId: string
}): Promise<boolean> {
  try {
    const session = await messagePickup.getLiveModeSession({
      connectionId,
      role: DidCommMessagePickupSessionRole.MessageHolder,
    })
    if (!session) return false

    logger.debug('Found a local session. Delivering messages from queue.', { connectionId })
    await messagePickup.deliverMessagesFromQueue({ pickupSessionId: session.id })
    logger.debug('Successfully delivered queued messages to a local session.', { connectionId })
    return true
  } catch (error) {
    logger.debug('Unable to deliver queued messages to a local session.', { connectionId, error })
    return false
  }
}
