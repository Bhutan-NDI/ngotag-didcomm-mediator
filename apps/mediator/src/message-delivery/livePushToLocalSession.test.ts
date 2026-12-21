import type { AgentContext } from '@credo-ts/core'
import {
  DidCommEnvelopeService,
  DidCommMessageDeliveryV2Message,
  DidCommMessagePickupSessionRole,
  DidCommMessagePickupSessionService,
  DidCommTransportService,
} from '@credo-ts/didcomm'
import { describe, expect, test, vi } from 'vitest'

import { livePushToLocalSession } from './livePushToLocalSession.js'

const payload = { protected: 'p', iv: 'i', ciphertext: 'c', tag: 't' }
const keys = { recipientKeys: [], routingKeys: [], senderKey: null }

function setup({
  protocolVersion = 'v2',
  transportSession = true,
  sessionKeys = true,
}: {
  protocolVersion?: string
  transportSession?: boolean
  sessionKeys?: boolean
} = {}) {
  const getLiveSessionByConnectionId = vi.fn((_context: AgentContext, options: { connectionId: string }) =>
    options.connectionId === 'live' ? { id: 'pickup', transportSessionId: 'socket', protocolVersion } : undefined
  )
  const send = vi.fn(async () => {})
  const findSessionById = vi.fn(() =>
    transportSession ? { id: 'socket', type: 'WebSocket', keys: sessionKeys ? keys : undefined, send } : undefined
  )
  const packMessage = vi.fn(async () => ({ ...payload, ciphertext: 'packed' }))
  const agentContext = {
    resolve: (token: unknown) => {
      if (token === DidCommMessagePickupSessionService) return { getLiveSessionByConnectionId }
      if (token === DidCommTransportService) return { findSessionById }
      if (token === DidCommEnvelopeService) return { packMessage }
      throw new Error(`Unexpected resolve of ${String(token)}`)
    },
  } as unknown as AgentContext
  return { agentContext, getLiveSessionByConnectionId, findSessionById, packMessage, send }
}

describe('livePushToLocalSession', () => {
  test("sends the message as Credo's pickup v2 delivery, packed for the live session's keys, on that session", async () => {
    const { agentContext, getLiveSessionByConnectionId, packMessage, send } = setup()

    const push = livePushToLocalSession(agentContext, 'live')
    await push?.({ id: '123001', receivedAt: new Date(7), encryptedMessage: payload })

    expect(getLiveSessionByConnectionId).toHaveBeenCalledWith(agentContext, {
      connectionId: 'live',
      role: DidCommMessagePickupSessionRole.MessageHolder,
    })
    const [, delivery, packedFor] = packMessage.mock.calls[0] as unknown as [
      AgentContext,
      DidCommMessageDeliveryV2Message,
      unknown,
    ]
    expect(delivery).toBeInstanceOf(DidCommMessageDeliveryV2Message)
    expect(delivery.appendedAttachments).toHaveLength(1)
    // The attachment id is the queue id: the recipient's messages-received acknowledges it by that id.
    expect(delivery.appendedAttachments?.[0].id).toBe('123001')
    expect(delivery.appendedAttachments?.[0].lastmodTime).toEqual(new Date(7))
    expect(delivery.appendedAttachments?.[0].getDataAsJson()).toEqual(payload)
    expect(packedFor).toBe(keys)
    expect(send).toHaveBeenCalledWith(agentContext, { ...payload, ciphertext: 'packed' })
  })

  test('rejects when the session cannot take the message, so the caller keeps it queued', async () => {
    const { agentContext, send } = setup()
    send.mockRejectedValueOnce(new Error('socket closed'))

    const push = livePushToLocalSession(agentContext, 'live')

    await expect(push?.({ id: '1', receivedAt: new Date(), encryptedMessage: payload })).rejects.toThrow(
      'socket closed'
    )
  })

  test('offers no push without a pickup v2 live session on this instance, its socket, or its keys', () => {
    expect(livePushToLocalSession(setup().agentContext, 'offline')).toBeUndefined()
    expect(livePushToLocalSession(setup({ protocolVersion: 'v1' }).agentContext, 'live')).toBeUndefined()
    expect(livePushToLocalSession(setup({ transportSession: false }).agentContext, 'live')).toBeUndefined()
    expect(livePushToLocalSession(setup({ sessionKeys: false }).agentContext, 'live')).toBeUndefined()
  })
})
