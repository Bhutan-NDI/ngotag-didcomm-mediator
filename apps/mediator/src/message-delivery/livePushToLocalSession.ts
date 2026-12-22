import { type AgentContext, EventEmitter } from '@credo-ts/core'
import {
  DidCommAttachment,
  DidCommEnvelopeService,
  DidCommEventTypes,
  DidCommMessageDeliveryV2Message,
  DidCommMessagePickupSessionRole,
  DidCommMessagePickupSessionService,
  type DidCommMessageSentEvent,
  DidCommOutboundMessageContext,
  DidCommTransportService,
  OutboundMessageSendStatus,
  type QueuedDidCommMessage,
} from '@credo-ts/didcomm'

/** Sends one queued message to the recipient's live session; rejects when the session cannot take it. */
export type LivePush = (message: QueuedDidCommMessage) => Promise<void>

/**
 * Returns a push for the connection's pickup v2 live session on this instance, or undefined when there is none.
 *
 * The push sends the same `delivery` message Credo's `deliverMessagesFromQueue` sends for this message (one
 * attachment, its queue id as the attachment id, so the recipient's `messages-received` acknowledges it), packed for
 * the session's keys and written to that session only (the steps of Credo's `sendMessageToSession`). Unlike
 * `DidCommMessageSender.sendMessage`, a failed write is not retried through other transports or queued again: the
 * caller still holds the message in the queue. A push that was sent raises `DidCommMessageSent` as `sendMessage` does,
 * so it is counted with every other delivery.
 */
export function livePushToLocalSession(agentContext: AgentContext, connectionId: string): LivePush | undefined {
  const liveSession = agentContext
    .resolve(DidCommMessagePickupSessionService)
    .getLiveSessionByConnectionId(agentContext, { connectionId, role: DidCommMessagePickupSessionRole.MessageHolder })
  if (!liveSession || liveSession.protocolVersion !== 'v2') return undefined

  const transportSession = agentContext.resolve(DidCommTransportService).findSessionById(liveSession.transportSessionId)
  const keys = transportSession?.keys
  if (!transportSession || !keys) return undefined

  const envelopeService = agentContext.resolve(DidCommEnvelopeService)
  return async (message) => {
    const delivery = new DidCommMessageDeliveryV2Message({
      attachments: [
        new DidCommAttachment({
          id: message.id,
          lastmodTime: message.receivedAt,
          data: { json: message.encryptedMessage },
        }),
      ],
    })
    const encryptedMessage = await envelopeService.packMessage(agentContext, delivery, keys)
    await transportSession.send(agentContext, encryptedMessage)
    agentContext.resolve(EventEmitter).emit<DidCommMessageSentEvent>(agentContext, {
      type: DidCommEventTypes.DidCommMessageSent,
      payload: {
        message: new DidCommOutboundMessageContext(delivery, { agentContext, sessionId: transportSession.id }),
        status: OutboundMessageSendStatus.SentToSession,
      },
    })
  }
}
