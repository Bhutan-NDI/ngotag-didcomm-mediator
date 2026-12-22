import type { Logger } from '@credo-ts/core'
import { type DidCommMessagePickupSession, DidCommMessagePickupSessionRole } from '@credo-ts/didcomm'
import { describe, expect, test, vi } from 'vitest'

import { deliverToLocalSession } from './deliverToLocalSession.js'

const logger = { debug: vi.fn(), warn: vi.fn() } as unknown as Logger

function setup({
  session = true,
  deliver = async () => {},
}: {
  session?: boolean
  deliver?: () => Promise<void>
} = {}) {
  const messagePickup = {
    getLiveModeSession: vi.fn(async () => (session ? ({ id: 'pickup-1' } as DidCommMessagePickupSession) : undefined)),
    deliverMessagesFromQueue: vi.fn(async () => {
      await deliver()
      return undefined
    }),
  }
  const run = () =>
    deliverToLocalSession({
      messagePickup,
      logger,
      connectionId: 'c1',
    })
  return { messagePickup, run }
}

describe('deliverToLocalSession', () => {
  test("delivers the queue to the connection's live session here", async () => {
    const { messagePickup, run } = setup()

    await expect(run()).resolves.toBe(true)
    expect(messagePickup.getLiveModeSession).toHaveBeenCalledWith({
      connectionId: 'c1',
      role: DidCommMessagePickupSessionRole.MessageHolder,
    })
    expect(messagePickup.deliverMessagesFromQueue).toHaveBeenCalledWith({ pickupSessionId: 'pickup-1' })
  })

  test('does nothing without a live session here', async () => {
    const { messagePickup, run } = setup({ session: false })

    await expect(run()).resolves.toBe(false)
    expect(messagePickup.deliverMessagesFromQueue).not.toHaveBeenCalled()
  })

  test('reports a failed delivery, so the caller can route or notify', async () => {
    const { run } = setup({
      deliver: async () => {
        throw new Error('Message is undeliverable')
      },
    })

    await expect(run()).resolves.toBe(false)
  })
})
