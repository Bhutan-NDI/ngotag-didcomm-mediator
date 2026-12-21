import type { AgentContext, Logger } from '@credo-ts/core'
import { type DidCommMessagePickupApi, DidCommMessagePickupSessionRole } from '@credo-ts/didcomm'

import type { ClaimTrackingQueueTransportRepository } from './ClaimTrackingQueueTransportRepository.js'

/**
 * Delivers a connection's queued messages to its live session on this instance. Resolves false when there is no such
 * session or the delivery failed, so the caller can route or notify instead.
 *
 * A pickup claims the messages it takes before sending them. When the send fails (typically: the session closed
 * meanwhile), those claims are given back, or the messages would stay hidden from the wallet's next pickup for the
 * claim TTL. Only claims taken during this attempt: earlier ones belong to deliveries still awaiting an
 * acknowledgement.
 */
export async function deliverToLocalSession({
  agentContext,
  messagePickup,
  claims,
  logger,
  connectionId,
  now = Date.now,
}: {
  agentContext: AgentContext
  messagePickup: Pick<DidCommMessagePickupApi, 'getLiveModeSession' | 'deliverMessagesFromQueue'>
  claims?: Pick<ClaimTrackingQueueTransportRepository, 'releaseHeldClaims'>
  logger: Logger
  connectionId: string
  now?: () => number
}): Promise<boolean> {
  const startedAt = now()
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
    await claims?.releaseHeldClaims(agentContext, connectionId, now(), startedAt).catch((releaseError: unknown) =>
      logger.warn('Unable to release the claims of a failed delivery; they lapse after the claim TTL', {
        connectionId,
        error: releaseError,
      })
    )
    return false
  }
}
