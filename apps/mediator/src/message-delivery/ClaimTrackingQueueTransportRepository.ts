import { type Agent, type AgentContext, EventEmitter } from '@credo-ts/core'
import type {
  AddMessageOptions,
  GetAvailableMessageCountOptions,
  QueuedDidCommMessage,
  RemoveMessagesOptions,
  TakeFromQueueOptions,
} from '@credo-ts/didcomm'

import type { ExtendedQueueTransportRepository } from '../config/messagePickupLoader.js'
import { type DidcommMessageQueuedEvent, MediatorEventTypes } from '../events.js'
import type { LivePush } from './livePushToLocalSession.js'

/** A claim a take holds on a message, as the backend reported it. */
export interface HeldClaim {
  messageId: string
  claimedUntil: number
  recipientDids: string[]
}

/** A backend whose takes claim messages, and which can give a claim back before it lapses. */
export interface ClaimReleasingQueue {
  releaseClaims(agentContext: AgentContext, options: { connectionId: string; claims: HeldClaim[] }): Promise<number>
}

/** A backend that can tell a message's id before writing it, and write it already claimed. */
export interface PreClaimingQueue {
  createMessageId(receivedAt: Date): string
  addMessage(
    agentContext: AgentContext,
    options: AddMessageOptions & { messageId?: string; claimedUntil?: number; announce?: boolean }
  ): Promise<string> | string
}

/** Finds the push for a connection's live session on this instance, if it has one. */
export type FindLivePush = (agentContext: AgentContext, connectionId: string) => LivePush | undefined

type TakenMessage = QueuedDidCommMessage & { claimedUntil?: number; recipientDids?: string[] }

interface TrackedClaim extends HeldClaim {
  takenAt: number
}

/**
 * Remembers the claims this instance's takes hold until the recipient acknowledges the messages, so they can be
 * given back early when the live session they were sent to closes (see wireLiveSessionClaimRelease). Without that,
 * a message pushed into a closing socket stays hidden for the whole claim TTL, and the recipient's reconnect pickup
 * finds nothing.
 *
 * Only in-memory bookkeeping is added to a take or an acknowledgement; the backend calls are unchanged. A backend
 * without claims (or without releaseClaims) is passed through untouched.
 */
export class ClaimTrackingQueueTransportRepository implements ExtendedQueueTransportRepository {
  private readonly claimsByConnection = new Map<string, Map<string, TrackedClaim>>()
  /** Writes of pushed-first messages still in flight, by connection key and message id. */
  private readonly pendingWrites = new Map<string, Promise<unknown>>()
  private findLivePush?: FindLivePush
  private lastSweepAt: number

  public constructor(
    private readonly inner: ExtendedQueueTransportRepository & Partial<ClaimReleasingQueue> & Partial<PreClaimingQueue>,
    /** The backend's claim TTL: how long a pushed-first message stays claimed, and how often lapsed claims are swept. */
    private readonly claimTtlMs: number,
    private readonly now: () => number = Date.now
  ) {
    this.lastSweepAt = now()
  }

  /**
   * Turns on push-first delivery: a message for a connection with a live session here is pushed on it while the
   * backend writes it (already claimed), instead of after the write and a read back. Needs a backend that can
   * pre-claim and release claims; otherwise messages are queued and delivered as before.
   */
  public enableLivePushFirst(findLivePush: FindLivePush): void {
    if (this.inner.createMessageId && this.releasesClaims) this.findLivePush = findLivePush
  }

  public get releasesClaims(): boolean {
    return typeof this.inner.releaseClaims === 'function'
  }

  public initialize(agent: Agent): Promise<void> {
    return this.inner.initialize?.(agent) ?? Promise.resolve()
  }

  public getPoolStats() {
    return this.inner.getPoolStats?.() ?? null
  }

  public shutdown(agentContext: AgentContext): Promise<void> {
    this.claimsByConnection.clear()
    return this.inner.shutdown?.(agentContext) ?? Promise.resolve()
  }

  public assertMessageFits(
    options: Pick<AddMessageOptions, 'recipientDids' | 'payload'> & { telemetry?: Record<string, string> }
  ): void {
    this.inner.assertMessageFits?.(options)
  }

  public getAvailableMessageCount(
    agentContext: AgentContext,
    options: GetAvailableMessageCountOptions
  ): Promise<number> | number {
    return this.inner.getAvailableMessageCount(agentContext, options)
  }

  public async addMessage(agentContext: AgentContext, options: AddMessageOptions): Promise<string> {
    const push = this.findLivePush?.(agentContext, options.connectionId)
    if (!push || !this.inner.createMessageId) return await this.inner.addMessage(agentContext, options)

    // The message goes out on the live session while it is written. It is written already claimed and its claim
    // is tracked like a take's, so no take returns it meanwhile, its acknowledgement removes it, and a session that
    // closes before the acknowledgement gives it back (wireLiveSessionClaimRelease).
    const { connectionId } = options
    const key = this.key(agentContext, connectionId)
    const receivedAt = options.receivedAt ?? new Date(this.now())
    const messageId = this.inner.createMessageId(receivedAt)
    const takenAt = this.now()
    const claimedUntil = takenAt + this.claimTtlMs
    this.track(key, { messageId, claimedUntil, recipientDids: options.recipientDids, takenAt })

    // The push starts first, so the write's own preparation does not run ahead of it. Both are registered in this
    // same tick, before an acknowledgement could arrive.
    const pushed = push({ id: messageId, receivedAt, encryptedMessage: options.payload }).then(
      () => true,
      (error: unknown) => {
        agentContext.config.logger.debug('Live push failed; the message stays queued', { connectionId, error })
        return false
      }
    )
    // Not announced as queued: that would start a pickup from the queue for this live session, which finds the
    // message claimed, or, if the session closes meanwhile, takes it after the release and sends it into the closed
    // session, hiding it again for the claim TTL. A failed push announces it below.
    const written = Promise.resolve().then(() =>
      this.inner.addMessage(agentContext, { ...options, receivedAt, messageId, claimedUntil, announce: false })
    )
    const writeKey = `${key}:${messageId}`
    this.pendingWrites.set(writeKey, written)

    try {
      await written
    } catch (error) {
      this.forget(key, [messageId])
      throw error
    } finally {
      this.pendingWrites.delete(writeKey)
    }

    void pushed.then(async (delivered) => {
      if (delivered) return
      // Give the claim back and hand the message to the queued path: another instance's live session, or a push
      // notification. A claim the closed session's release already gave back is not released twice.
      const released = await this.releaseTracked(agentContext, connectionId, [messageId]).catch(() => 0)
      if (released > 0) {
        agentContext.resolve(EventEmitter).emit<DidcommMessageQueuedEvent>(agentContext, {
          type: MediatorEventTypes.DidCommMessageQueued,
          payload: { connectionId },
        })
      }
    })
    return messageId
  }

  public async takeFromQueue(agentContext: AgentContext, options: TakeFromQueueOptions): Promise<TakenMessage[]> {
    const messages: TakenMessage[] = await this.inner.takeFromQueue(agentContext, options)
    if (options.deleteMessages || !this.releasesClaims) return messages

    const takenAt = this.now()
    const key = this.key(agentContext, options.connectionId)
    for (const message of messages) {
      if (message.claimedUntil === undefined) continue
      this.track(key, {
        messageId: message.id,
        claimedUntil: message.claimedUntil,
        recipientDids: message.recipientDids ?? [],
        takenAt,
      })
    }
    return messages
  }

  public async removeMessages(agentContext: AgentContext, options: RemoveMessagesOptions): Promise<void> {
    const key = this.key(agentContext, options.connectionId)
    // An acknowledgement can overtake the write of a pushed-first message; remove it once it exists.
    await this.writesSettled(key, options.messageIds)
    await this.inner.removeMessages(agentContext, options)
    this.forget(key, options.messageIds)
  }

  /**
   * Gives back the unacknowledged, unexpired claims this instance took for a connection at or before `takenBefore`
   * (and, when given, at or after `takenAfter`). Resolves with the number the backend released (a claim already
   * acknowledged or taken again is left alone).
   */
  public async releaseHeldClaims(
    agentContext: AgentContext,
    connectionId: string,
    takenBefore: number,
    takenAfter = Number.NEGATIVE_INFINITY
  ): Promise<number> {
    if (!this.inner.releaseClaims) return 0

    const key = this.key(agentContext, connectionId)
    const claims = this.claimsByConnection.get(key)
    if (!claims) return 0

    const now = this.now()
    const toRelease: HeldClaim[] = []
    for (const [messageId, claim] of claims) {
      if (claim.takenAt > takenBefore || claim.takenAt < takenAfter) continue
      claims.delete(messageId)
      if (claim.claimedUntil > now) {
        toRelease.push({
          messageId: claim.messageId,
          claimedUntil: claim.claimedUntil,
          recipientDids: claim.recipientDids,
        })
      }
    }
    if (claims.size === 0) this.claimsByConnection.delete(key)
    if (toRelease.length === 0) return 0

    // A pushed-first message's claim exists only once its write has landed.
    await this.writesSettled(
      key,
      toRelease.map((claim) => claim.messageId)
    )
    return this.inner.releaseClaims(agentContext, { connectionId, claims: toRelease })
  }

  /** Releases the given tracked claims now, if they are still held. */
  private async releaseTracked(
    agentContext: AgentContext,
    connectionId: string,
    messageIds: string[]
  ): Promise<number> {
    if (!this.inner.releaseClaims) return 0
    const key = this.key(agentContext, connectionId)
    const claims = this.claimsByConnection.get(key)
    if (!claims) return 0
    const now = this.now()
    const toRelease: HeldClaim[] = []
    for (const messageId of messageIds) {
      const claim = claims.get(messageId)
      if (!claim) continue
      claims.delete(messageId)
      if (claim.claimedUntil > now) {
        toRelease.push({ messageId, claimedUntil: claim.claimedUntil, recipientDids: claim.recipientDids })
      }
    }
    if (claims.size === 0) this.claimsByConnection.delete(key)
    if (toRelease.length === 0) return 0
    return this.inner.releaseClaims(agentContext, { connectionId, claims: toRelease })
  }

  private track(key: string, claim: TrackedClaim): void {
    this.sweepExpired(claim.takenAt)
    let claims = this.claimsByConnection.get(key)
    if (!claims) {
      claims = new Map()
      this.claimsByConnection.set(key, claims)
    }
    claims.set(claim.messageId, claim)
  }

  private forget(key: string, messageIds: string[]): void {
    const claims = this.claimsByConnection.get(key)
    if (!claims) return
    for (const messageId of messageIds) claims.delete(messageId)
    if (claims.size === 0) this.claimsByConnection.delete(key)
  }

  private async writesSettled(key: string, messageIds: string[]): Promise<void> {
    if (this.pendingWrites.size === 0) return
    const pending = messageIds.flatMap((messageId) => {
      const write = this.pendingWrites.get(`${key}:${messageId}`)
      return write ? [write] : []
    })
    if (pending.length > 0) await Promise.allSettled(pending)
  }

  /** Number of claims held in memory, for tests. */
  public get trackedClaimCount(): number {
    let count = 0
    for (const claims of this.claimsByConnection.values()) count += claims.size
    return count
  }

  private sweepExpired(now: number): void {
    if (now - this.lastSweepAt < this.claimTtlMs) return
    this.lastSweepAt = now
    for (const [key, claims] of this.claimsByConnection) {
      for (const [messageId, claim] of claims) if (claim.claimedUntil <= now) claims.delete(messageId)
      if (claims.size === 0) this.claimsByConnection.delete(key)
    }
  }

  private key(agentContext: AgentContext, connectionId: string): string {
    return `${agentContext.contextCorrelationId}:${connectionId}`
  }
}
