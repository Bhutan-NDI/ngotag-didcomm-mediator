import { type AgentContext, EventEmitter } from '@credo-ts/core'
import type { QueuedDidCommMessage, TakeFromQueueOptions } from '@credo-ts/didcomm'
import { describe, expect, test, vi } from 'vitest'

import type { ExtendedQueueTransportRepository } from '../config/messagePickupLoader.js'
import { MediatorEventTypes } from '../events.js'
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

function deferred<T = void>() {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

const flush = () => new Promise((resolve) => setImmediate(resolve))

function setupPushFirst({ preClaiming = true }: { preClaiming?: boolean } = {}) {
  const base = setup()
  const order: string[] = []
  const write = deferred<string>()
  const push = deferred()
  const emitted: unknown[] = []
  const emitter = { emit: vi.fn((_context: AgentContext, event: unknown) => emitted.push(event)) }
  const context = {
    contextCorrelationId: 'mediator',
    config: { logger: { debug: vi.fn() } },
    resolve: (token: unknown) => {
      expect(token).toBe(EventEmitter)
      return emitter
    },
  } as unknown as AgentContext
  base.inner.addMessage.mockImplementation(async () => {
    order.push('write')
    return write.promise
  })
  const inner = base.inner as typeof base.inner & { createMessageId?: (receivedAt: Date) => string }
  if (preClaiming) inner.createMessageId = (receivedAt: Date) => `${receivedAt.getTime()}001`
  const livePush = vi.fn(async () => {
    order.push('push')
    return push.promise
  })
  const findLivePush = vi.fn((_context: AgentContext, connectionId: string) =>
    connectionId === 'live' ? livePush : undefined
  )
  base.queue.enableLivePushFirst(findLivePush)
  const add = (connectionId = 'live') =>
    base.queue.addMessage(context, {
      connectionId,
      recipientDids: ['did:key:r'],
      payload: { protected: '', iv: '', ciphertext: 'c', tag: '' },
      receivedAt: new Date(5),
    })
  return { ...base, context, order, write, push, emitted, livePush, findLivePush, add }
}

describe('ClaimTrackingQueueTransportRepository release window', () => {
  test('gives back only the claims taken inside the window', async () => {
    const { queue, next, released, advance, now } = setup()
    next.push(message('early', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })
    advance(10)
    const attemptStart = now()
    next.push(message('attempt', now() + TTL))
    await queue.takeFromQueue(agentContext, { connectionId: 'c1' })

    await expect(queue.releaseHeldClaims(agentContext, 'c1', now(), attemptStart)).resolves.toBe(1)
    expect(released.map((call) => call.claims.map((claim) => claim.messageId))).toEqual([['attempt']])
    // The earlier claim stays tracked, for its own session's acknowledgement or release.
    expect(queue.trackedClaimCount).toBe(1)
  })
})

describe('ClaimTrackingQueueTransportRepository push-first', () => {
  test('pushes a message for a live session before its write, and writes it claimed under the same id', async () => {
    const { add, inner, livePush, order, write, push, queue, now } = setupPushFirst()
    const added = add()
    await flush()

    expect(order).toEqual(['push', 'write'])
    expect(livePush).toHaveBeenCalledWith({
      id: '5001',
      receivedAt: new Date(5),
      encryptedMessage: { protected: '', iv: '', ciphertext: 'c', tag: '' },
    })
    expect(inner.addMessage).toHaveBeenCalledWith(
      expect.anything(),
      // Not announced as queued: a pickup started for it could take it after a release and send it nowhere.
      expect.objectContaining({ connectionId: 'live', messageId: '5001', claimedUntil: now() + TTL, announce: false })
    )
    expect(queue.trackedClaimCount).toBe(1)

    write.resolve('5001')
    push.resolve()
    await expect(added).resolves.toBe('5001')
  })

  test('resolves only once the message is written, even when the push is already done', async () => {
    const { add, write, push } = setupPushFirst()
    let settled = false
    const added = add().then(() => {
      settled = true
    })
    push.resolve()
    await flush()
    expect(settled).toBe(false)

    write.resolve('5001')
    await added
    expect(settled).toBe(true)
  })

  test('applies an acknowledgement that overtakes the write once the write lands', async () => {
    const { add, context, inner, write, push, queue } = setupPushFirst()
    const added = add()
    push.resolve()
    await flush()

    const removed = queue.removeMessages(context, { connectionId: 'live', messageIds: ['5001'] })
    await flush()
    expect(inner.removeMessages).not.toHaveBeenCalled()

    write.resolve('5001')
    await Promise.all([added, removed])
    expect(inner.removeMessages).toHaveBeenCalledWith(context, { connectionId: 'live', messageIds: ['5001'] })
    expect(queue.trackedClaimCount).toBe(0)
  })

  test('releases the claim of a closed session only once the write has landed', async () => {
    const { add, context, inner, write, push, queue, now } = setupPushFirst()
    const added = add()
    push.resolve()
    await flush()

    const released = queue.releaseHeldClaims(context, 'live', now())
    await flush()
    expect(inner.releaseClaims).not.toHaveBeenCalled()

    write.resolve('5001')
    await expect(released).resolves.toBe(1)
    await added
    expect(inner.releaseClaims).toHaveBeenCalledWith(context, {
      connectionId: 'live',
      claims: [{ messageId: '5001', claimedUntil: now() + TTL, recipientDids: ['did:key:r'] }],
    })
  })

  test('gives the claim back and hands the message to the queued path when the push fails', async () => {
    const { add, context, inner, write, push, emitted, queue } = setupPushFirst()
    write.resolve('5001')
    push.reject(new Error('socket closed'))
    await add()
    await flush()

    expect(inner.releaseClaims).toHaveBeenCalledWith(context, expect.objectContaining({ connectionId: 'live' }))
    expect(emitted).toEqual([{ type: MediatorEventTypes.DidCommMessageQueued, payload: { connectionId: 'live' } }])
    expect(queue.trackedClaimCount).toBe(0)
  })

  test('does not release twice or announce the message when the closed session already gave the claim back', async () => {
    const { add, context, inner, write, push, emitted, queue, now } = setupPushFirst()
    write.resolve('5001')
    const added = add()
    await flush()
    await queue.releaseHeldClaims(context, 'live', now())
    push.reject(new Error('socket closed'))
    await added
    await flush()

    expect(inner.releaseClaims).toHaveBeenCalledTimes(1)
    expect(emitted).toEqual([])
  })

  test('forgets the claim and fails when the write fails', async () => {
    const { add, write, push, queue } = setupPushFirst()
    push.resolve()
    write.reject(new Error('throttled'))
    await expect(add()).rejects.toThrow('throttled')
    expect(queue.trackedClaimCount).toBe(0)
  })

  test('queues as before for a connection without a live session here', async () => {
    const { add, inner, livePush, write, queue } = setupPushFirst()
    write.resolve('queued')
    await expect(add('offline')).resolves.toBe('queued')
    expect(livePush).not.toHaveBeenCalled()
    expect(inner.addMessage).toHaveBeenCalledWith(
      expect.anything(),
      expect.not.objectContaining({ messageId: expect.anything() })
    )
    expect(queue.trackedClaimCount).toBe(0)
  })

  test('stays off for a backend that cannot write a message already claimed', async () => {
    const { add, livePush, findLivePush, write } = setupPushFirst({ preClaiming: false })
    write.resolve('queued')
    await add()
    expect(findLivePush).not.toHaveBeenCalled()
    expect(livePush).not.toHaveBeenCalled()
  })
})
