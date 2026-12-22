import { EventEmitter as NodeEventEmitter } from 'node:events'
import type { AgentContext, EventEmitter, Logger } from '@credo-ts/core'
import { DidCommMessagePickupEventTypes, DidCommMessagePickupSessionRole } from '@credo-ts/didcomm'
import { afterEach, describe, expect, test, vi } from 'vitest'

import { MediatorEventTypes } from '../events.js'
import { RECONNECT_GRACE_MS, wireLiveSessionClaimRelease } from './liveSessionClaimRelease.js'

const agentContext = { contextCorrelationId: 'mediator' } as AgentContext

function setup({
  released = 1,
  releasesClaims = true,
}: {
  released?: number | Promise<number>
  releasesClaims?: boolean
} = {}) {
  const emitter = new NodeEventEmitter()
  const events = {
    on: (type: string, listener: (event: unknown) => void) => emitter.on(type, listener),
    off: (type: string, listener: (event: unknown) => void) => emitter.off(type, listener),
    emit: (_context: AgentContext, event: { type: string }) => emitter.emit(event.type, event),
  } as unknown as EventEmitter
  const queued: string[] = []
  emitter.on(MediatorEventTypes.DidCommMessageQueued, (event: { payload: { connectionId: string } }) =>
    queued.push(event.payload.connectionId)
  )
  const queue = {
    releasesClaims,
    releaseHeldClaims: vi.fn(async () => await released),
  }
  const messagePickup = { deliverMessagesFromQueue: vi.fn(async () => undefined) }
  const logger = { debug: vi.fn(), warn: vi.fn() } as unknown as Logger
  const stop = wireLiveSessionClaimRelease({ agentContext, events, messagePickup, queue, logger })

  const session = (
    id: string,
    connectionId = 'connection-1',
    role = DidCommMessagePickupSessionRole.MessageHolder
  ) => ({
    payload: { session: { id, connectionId, role, protocolVersion: 'v2', transportSessionId: `transport-${id}` } },
  })
  const removed = (id: string, connectionId?: string, role?: DidCommMessagePickupSessionRole) =>
    emitter.emit(DidCommMessagePickupEventTypes.LiveSessionRemoved, session(id, connectionId, role))
  const saved = (id: string, connectionId?: string, role?: DidCommMessagePickupSessionRole) =>
    emitter.emit(DidCommMessagePickupEventTypes.LiveSessionSaved, session(id, connectionId, role))

  return { queue, messagePickup, queued, removed, saved, stop }
}

const settle = () => new Promise((resolve) => setImmediate(resolve))

describe('wireLiveSessionClaimRelease', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  test('releases the claims of a closed live session, taken up to the moment it closed', async () => {
    const { queue, removed, stop } = setup()
    const before = Date.now()
    removed('old')
    expect(queue.releaseHeldClaims).toHaveBeenCalledOnce()
    const [context, connectionId, takenBefore] = queue.releaseHeldClaims.mock.calls[0] as unknown as [
      AgentContext,
      string,
      number,
    ]
    expect(context).toBe(agentContext)
    expect(connectionId).toBe('connection-1')
    expect(takenBefore).toBeGreaterThanOrEqual(before)
    stop()
  })

  test('pushes what it released on the next live session, even when the release finishes after it opens', async () => {
    let finishRelease!: (count: number) => void
    const { messagePickup, removed, saved, stop } = setup({
      released: new Promise<number>((resolve) => {
        finishRelease = resolve
      }),
    })
    removed('old')
    saved('new')
    await settle()
    expect(messagePickup.deliverMessagesFromQueue).not.toHaveBeenCalled()

    finishRelease(2)
    await settle()
    expect(messagePickup.deliverMessagesFromQueue).toHaveBeenCalledExactlyOnceWith({ pickupSessionId: 'new' })
    stop()
  })

  test('does nothing more when the closed session held no claims', async () => {
    vi.useFakeTimers()
    const { messagePickup, queued, removed, saved, stop } = setup({ released: 0 })
    removed('old')
    await vi.advanceTimersByTimeAsync(RECONNECT_GRACE_MS * 2)
    saved('new')
    await vi.advanceTimersByTimeAsync(0)
    expect(messagePickup.deliverMessagesFromQueue).not.toHaveBeenCalled()
    expect(queued).toEqual([])
    stop()
  })

  test('routes or notifies after the reconnect grace, and still pushes if the session opens later', async () => {
    vi.useFakeTimers()
    const { messagePickup, queued, removed, saved, stop } = setup()
    removed('old')
    await vi.advanceTimersByTimeAsync(RECONNECT_GRACE_MS - 1)
    expect(queued).toEqual([])
    await vi.advanceTimersByTimeAsync(1)
    expect(queued).toEqual(['connection-1'])

    saved('new')
    await vi.advanceTimersByTimeAsync(0)
    expect(messagePickup.deliverMessagesFromQueue).toHaveBeenCalledExactlyOnceWith({ pickupSessionId: 'new' })
    stop()
  })

  test('does not route or notify when the connection is back within the grace', async () => {
    vi.useFakeTimers()
    const { messagePickup, queued, removed, saved, stop } = setup()
    removed('old')
    await vi.advanceTimersByTimeAsync(100)
    saved('new')
    await vi.advanceTimersByTimeAsync(RECONNECT_GRACE_MS * 2)
    expect(messagePickup.deliverMessagesFromQueue).toHaveBeenCalledOnce()
    expect(queued).toEqual([])
    stop()
  })

  test('a live session of another connection does not take the release', async () => {
    const { messagePickup, removed, saved, stop } = setup()
    removed('old', 'connection-1')
    saved('other', 'connection-2')
    await settle()
    expect(messagePickup.deliverMessagesFromQueue).not.toHaveBeenCalled()
    saved('new', 'connection-1')
    await settle()
    expect(messagePickup.deliverMessagesFromQueue).toHaveBeenCalledExactlyOnceWith({ pickupSessionId: 'new' })
    stop()
  })

  test('ignores sessions where this agent is the recipient', async () => {
    const { queue, removed, stop } = setup()
    removed('old', 'connection-1', DidCommMessagePickupSessionRole.Recipient)
    expect(queue.releaseHeldClaims).not.toHaveBeenCalled()
    stop()
  })

  test('is not wired for a backend without claims', async () => {
    const { queue, removed, stop } = setup({ releasesClaims: false })
    removed('old')
    expect(queue.releaseHeldClaims).not.toHaveBeenCalled()
    stop()
  })

  test('a failed release is logged and leaves the claims to lapse', async () => {
    const { messagePickup, removed, saved, stop } = setup({ released: Promise.reject(new Error('storage down')) })
    removed('old')
    saved('new')
    await settle()
    expect(messagePickup.deliverMessagesFromQueue).not.toHaveBeenCalled()
    stop()
  })

  test('stops listening when stopped', async () => {
    const { queue, removed, stop } = setup()
    stop()
    removed('old')
    expect(queue.releaseHeldClaims).not.toHaveBeenCalled()
  })
})
