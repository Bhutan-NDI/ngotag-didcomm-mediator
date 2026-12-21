import type { AgentContext } from '@credo-ts/core'
import type { QueuedDidCommMessage, TakeFromQueueOptions } from '@credo-ts/didcomm'
import { describe, expect, test, vi } from 'vitest'

import type { ExtendedQueueTransportRepository } from '../config/messagePickupLoader.js'
import { ClaimTrackingQueueTransportRepository, type HeldClaim } from './ClaimTrackingQueueTransportRepository.js'

const agentContext = { contextCorrelationId: 'mediator' } as AgentContext
const TTL = 30_000

function message(id: string, claimedUntil?: number): QueuedDidCommMessage & { claimedUntil?: number } {
  return {
    id,
    receivedAt: new Date(0),
    encryptedMessage: { protected: '', iv: '', ciphertext: id, tag: '' },
    recipientDids: [`did:key:${id}`],
    ...(claimedUntil === undefined ? {} : { claimedUntil }),
  } as QueuedDidCommMessage & { claimedUntil?: number }
}

function setup({ withRelease = true }: { withRelease?: boolean } = {}) {
  let clock = 1_000_000
  const next: Array<QueuedDidCommMessage & { claimedUntil?: number }> = []
  const released: Array<{ connectionId: string; claims: HeldClaim[] }> = []
  const inner = {
    getAvailableMessageCount: vi.fn(async () => 0),
    addMessage: vi.fn(async () => 'id'),
    removeMessages: vi.fn(async () => {}),
    takeFromQueue: vi.fn(async (_context: AgentContext, _options: TakeFromQueueOptions) => next.splice(0)),
    assertMessageFits: vi.fn(),
    ...(withRelease
      ? {
          releaseClaims: vi.fn(
            async (_context: AgentContext, options: { connectionId: string; claims: HeldClaim[] }) => {
              released.push(options)
              return options.claims.length
            }
          ),
        }
      : {}),
  } satisfies ExtendedQueueTransportRepository & Record<string, unknown>
  const queue = new ClaimTrackingQueueTransportRepository(inner, TTL, () => clock)
  return {
    queue,
    inner,
    next,
    released,
    advance: (ms: number) => {
      clock += ms
    },
    now: () => clock,
  }
}

describe('ClaimTrackingQueueTransportRepository', () => {
  test('releases the unacknowledged claims taken before the given time, with their claim and recipients', async () => {
    const { queue, next, released, advance, now } = setup()
    next.push(message('m1', now() + TTL), message('m2', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })
    await queue.removeMessages(agentContext, { connectionId: 'c1', messageIds: ['m1'] })
    const closedAt = now()

    advance(500)
    next.push(message('m3', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })

    expect(await queue.releaseHeldClaims(agentContext, 'c1', closedAt)).toBe(1)
    expect(released).toEqual([
      {
        connectionId: 'c1',
        claims: [{ messageId: 'm2', claimedUntil: closedAt + TTL, recipientDids: ['did:key:m2'] }],
      },
    ])
    // m3 was taken after the session closed: it belongs to the new one.
    expect(queue.trackedClaimCount).toBe(1)
  })

  test('does not release a claim that has already lapsed', async () => {
    const { queue, next, released, advance, now } = setup()
    next.push(message('m1', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })
    advance(TTL)
    expect(await queue.releaseHeldClaims(agentContext, 'c1', now())).toBe(0)
    expect(released).toEqual([])
    expect(queue.trackedClaimCount).toBe(0)
  })

  test('keeps connections apart', async () => {
    const { queue, next, released, now } = setup()
    next.push(message('m1', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })
    next.push(message('m2', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c2' })
    await queue.releaseHeldClaims(agentContext, 'c2', now())
    expect(released.map((release) => release.claims.map((claim) => claim.messageId))).toEqual([['m2']])
    expect(queue.trackedClaimCount).toBe(1)
  })

  test('does not track takes that delete, or messages without a claim', async () => {
    const { queue, next, now } = setup()
    next.push(message('m1', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1', deleteMessages: true })
    next.push(message('m2'))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })
    expect(queue.trackedClaimCount).toBe(0)
  })

  test('passes everything through, and tracks nothing, for a backend that cannot release claims', async () => {
    const { queue, inner, next, now } = setup({ withRelease: false })
    expect(queue.releasesClaims).toBe(false)
    next.push(message('m1', now() + TTL))
    const taken = await queue.takeFromQueue(agentContext, { connectionId: 'c1' })
    expect(taken.map((m) => m.id)).toEqual(['m1'])
    expect(queue.trackedClaimCount).toBe(0)
    expect(await queue.releaseHeldClaims(agentContext, 'c1', now())).toBe(0)
    queue.assertMessageFits({ recipientDids: [], payload: message('x').encryptedMessage })
    expect(inner.assertMessageFits).toHaveBeenCalledOnce()
  })

  test('drops lapsed claims of quiet connections from memory', async () => {
    const { queue, next, advance, now } = setup()
    next.push(message('m1', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'quiet' })
    advance(TTL + 1)
    next.push(message('m2', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'busy' })
    expect(queue.trackedClaimCount).toBe(1)
  })
})
