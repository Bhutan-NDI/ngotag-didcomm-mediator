import type { AgentContext, Logger } from '@credo-ts/core'
import { type DidCommMessagePickupSession, DidCommMessagePickupSessionRole } from '@credo-ts/didcomm'
import { describe, expect, test, vi } from 'vitest'

import { deliverToLocalSession } from './deliverToLocalSession.js'

const agentContext = { contextCorrelationId: 'mediator' } as AgentContext
const logger = { debug: vi.fn(), warn: vi.fn() } as unknown as Logger

function setup({
  session = true,
  deliver = async () => {},
}: {
  session?: boolean
  deliver?: () => Promise<void>
} = {}) {
  let clock = 1_000
  const messagePickup = {
    getLiveModeSession: vi.fn(async () => (session ? ({ id: 'pickup-1' } as DidCommMessagePickupSession) : undefined)),
    deliverMessagesFromQueue: vi.fn(async () => {
      // The pickup takes (and claims) messages before it sends them.
      clock += 5
      await deliver()
      return undefined
    }),
  }
  const claims = { releaseHeldClaims: vi.fn(async () => 1) }
  const run = () =>
    deliverToLocalSession({
      agentContext,
      messagePickup,
      claims,
      logger,
      connectionId: 'c1',
      now: () => clock,
    })
  return { messagePickup, claims, run }
}

describe('deliverToLocalSession', () => {
  test("delivers the queue to the connection's live session here", async () => {
    const { messagePickup, claims, run } = setup()

    await expect(run()).resolves.toBe(true)
    expect(messagePickup.getLiveModeSession).toHaveBeenCalledWith({
      connectionId: 'c1',
      role: DidCommMessagePickupSessionRole.MessageHolder,
    })
    expect(messagePickup.deliverMessagesFromQueue).toHaveBeenCalledWith({ pickupSessionId: 'pickup-1' })
    expect(claims.releaseHeldClaims).not.toHaveBeenCalled()
  })

  test('does nothing without a live session here', async () => {
    const { messagePickup, run } = setup({ session: false })

    await expect(run()).resolves.toBe(false)
    expect(messagePickup.deliverMessagesFromQueue).not.toHaveBeenCalled()
  })

  test('gives back only the claims this attempt took when the send fails', async () => {
    const { claims, run } = setup({
      deliver: async () => {
        throw new Error('Message is undeliverable')
      },
    })

    await expect(run()).resolves.toBe(false)
    // Taken between the start of the attempt (1000) and its failure (1005); earlier claims are left alone.
    expect(claims.releaseHeldClaims).toHaveBeenCalledWith(agentContext, 'c1', 1_005, 1_000)
  })

  test('still reports the failure when the release fails', async () => {
    const { claims, run } = setup({
      deliver: async () => {
        throw new Error('Message is undeliverable')
      },
    })
    claims.releaseHeldClaims.mockRejectedValueOnce(new Error('throttled'))

    await expect(run()).resolves.toBe(false)
  })
})
