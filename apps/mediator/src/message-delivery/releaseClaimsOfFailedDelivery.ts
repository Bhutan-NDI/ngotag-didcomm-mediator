import type { Logger } from '@credo-ts/core'
import { DidCommMessageDeliveryV2Message, type DidCommMessageSender } from '@credo-ts/didcomm'

import type { ClaimTrackingQueueTransportRepository } from './ClaimTrackingQueueTransportRepository.js'

/**
 * Gives back the claims of a pickup v2 `delivery` that could not be sent. A pickup claims the messages it takes before
 * sending them; when the send then fails (typically: the session closed meanwhile, after its own claims were already
 * released), they would stay hidden from the wallet's next pickup for the claim TTL.
 *
 * Every delivery taken from the queue is sent by the message sender, so this covers them all: Credo's own live delivery
 * after a forward (without Redis), Redis delivery, the delivery to a reopened live session, and the answer to a
 * wallet's delivery request. The error is still thrown to the caller. The sender is wrapped on its resolved singleton,
 * as in instrumentQueuedDelivery.
 */
export function releaseClaimsOfFailedDelivery(
  messageSender: Pick<DidCommMessageSender, 'sendMessage'>,
  claims: Pick<ClaimTrackingQueueTransportRepository, 'releaseMessageClaims'>,
  logger: Logger
): void {
  const originalSendMessage = messageSender.sendMessage.bind(messageSender)
  messageSender.sendMessage = async (outboundMessageContext, options) => {
    try {
      await originalSendMessage(outboundMessageContext, options)
    } catch (error) {
      const { agentContext, connection, message } = outboundMessageContext
      if (connection && message instanceof DidCommMessageDeliveryV2Message) {
        // The attachment ids are the queue ids.
        const messageIds = message.appendedAttachments?.map((attachment) => attachment.id) ?? []
        await claims.releaseMessageClaims(agentContext, connection.id, messageIds).catch((releaseError: unknown) =>
          logger.warn('Unable to release the claims of a failed delivery; they lapse after the claim TTL', {
            connectionId: connection.id,
            error: releaseError,
          })
        )
      }
      throw error
    }
  }
}
