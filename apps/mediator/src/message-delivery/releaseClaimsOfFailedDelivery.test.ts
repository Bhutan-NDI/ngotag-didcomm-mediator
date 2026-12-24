import type { AgentContext, Logger } from '@credo-ts/core'
import {
  DidCommAttachment,
  DidCommMessageDeliveryV2Message,
  type DidCommMessageSender,
  type DidCommOutboundMessageContext,
  DidCommTrustPingResponseMessage,
} from '@credo-ts/didcomm'
import { describe, expect, test, vi } from 'vitest'

import { releaseClaimsOfFailedDelivery } from './releaseClaimsOfFailedDelivery.js'

const agentContext = { contextCorrelationId: 'mediator' } as AgentContext
const undeliverable = new Error('Message is undeliverable')

const delivery = new DidCommMessageDeliveryV2Message({
  attachments: ['m1', 'm2'].map((id) => new DidCommAttachment({ id, data: { json: {} } })),
})

function setup(send: () => Promise<void>) {
  const sender = { sendMessage: vi.fn<DidCommMessageSender['sendMessage']>(send) }
  const claims = { releaseMessageClaims: vi.fn(async () => 2) }
  const logger = { warn: vi.fn() }
  releaseClaimsOfFailedDelivery(sender, claims, logger as unknown as Logger)
  const sendMessage = (message: unknown) =>
    sender.sendMessage({
      agentContext,
      connection: { id: 'c1' },
      message,
    } as unknown as DidCommOutboundMessageContext)
  return { claims, logger, sendMessage }
}

const fail = async () => {
  throw undeliverable
}

describe('releaseClaimsOfFailedDelivery', () => {
  test('gives back the claims of exactly the messages a failed delivery carried, and still fails', async () => {
    const { claims, sendMessage } = setup(fail)

    await expect(sendMessage(delivery)).rejects.toBe(undeliverable)
    expect(claims.releaseMessageClaims).toHaveBeenCalledExactlyOnceWith(agentContext, 'c1', ['m1', 'm2'])
  })

  test('keeps the claims of a delivery that was sent, until its acknowledgement', async () => {
    const { claims, sendMessage } = setup(async () => {})

    await sendMessage(delivery)
    expect(claims.releaseMessageClaims).not.toHaveBeenCalled()
  })

  test('leaves other failed messages alone', async () => {
    const { claims, sendMessage } = setup(fail)

    await expect(sendMessage(new DidCommTrustPingResponseMessage({ threadId: 'ping' }))).rejects.toBe(undeliverable)
    expect(claims.releaseMessageClaims).not.toHaveBeenCalled()
  })

  test('reports the delivery failure, not the failure to release', async () => {
    const { claims, logger, sendMessage } = setup(fail)
    claims.releaseMessageClaims.mockRejectedValueOnce(new Error('throttled'))

    await expect(sendMessage(delivery)).rejects.toBe(undeliverable)
    expect(logger.warn).toHaveBeenCalledOnce()
  })
})
