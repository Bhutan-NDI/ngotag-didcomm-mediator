import type { Agent, AgentContext } from '@credo-ts/core'
import type {
  AddMessageOptions,
  GetAvailableMessageCountOptions,
  QueuedDidCommMessage,
  RemoveMessagesOptions,
  TakeFromQueueOptions,
} from '@credo-ts/didcomm'

import type { ExtendedQueueTransportRepository } from '../config/messagePickupLoader.js'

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
  private lastSweepAt: number

  public constructor(
    private readonly inner: ExtendedQueueTransportRepository & Partial<ClaimReleasingQueue>,
    /** How often expired claims of connections that went quiet are dropped from memory. */
    private readonly sweepIntervalMs: number,
    private readonly now: () => number = Date.now
  ) {
    this.lastSweepAt = now()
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

  public addMessage(agentContext: AgentContext, options: AddMessageOptions): Promise<string> | string {
    return this.inner.addMessage(agentContext, options)
  }

  public async takeFromQueue(agentContext: AgentContext, options: TakeFromQueueOptions): Promise<TakenMessage[]> {
    const messages: TakenMessage[] = await this.inner.takeFromQueue(agentContext, options)
    if (options.deleteMessages || !this.releasesClaims) return messages

    const takenAt = this.now()
    this.sweepExpired(takenAt)
    const key = this.key(agentContext, options.connectionId)
    for (const message of messages) {
      if (message.claimedUntil === undefined) continue
      let claims = this.claimsByConnection.get(key)
      if (!claims) {
        claims = new Map()
        this.claimsByConnection.set(key, claims)
      }
      claims.set(message.id, {
        messageId: message.id,
        claimedUntil: message.claimedUntil,
        recipientDids: message.recipientDids ?? [],
        takenAt,
      })
    }
    return messages
  }

  public async removeMessages(agentContext: AgentContext, options: RemoveMessagesOptions): Promise<void> {
    await this.inner.removeMessages(agentContext, options)
    const key = this.key(agentContext, options.connectionId)
    const claims = this.claimsByConnection.get(key)
    if (!claims) return
    for (const messageId of options.messageIds) claims.delete(messageId)
    if (claims.size === 0) this.claimsByConnection.delete(key)
  }

  /**
   * Gives back the unacknowledged, unexpired claims this instance took for a connection at or before `takenBefore`.
   * Resolves with the number the backend released (a claim already acknowledged or taken again is left alone).
   */
  public async releaseHeldClaims(
    agentContext: AgentContext,
    connectionId: string,
    takenBefore: number
  ): Promise<number> {
    if (!this.inner.releaseClaims) return 0

    const key = this.key(agentContext, connectionId)
    const claims = this.claimsByConnection.get(key)
    if (!claims) return 0

    const now = this.now()
    const toRelease: HeldClaim[] = []
    for (const [messageId, claim] of claims) {
      if (claim.takenAt > takenBefore) continue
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

    return this.inner.releaseClaims(agentContext, { connectionId, claims: toRelease })
  }

  /** Number of claims held in memory, for tests. */
  public get trackedClaimCount(): number {
    let count = 0
    for (const claims of this.claimsByConnection.values()) count += claims.size
    return count
  }

  private sweepExpired(now: number): void {
    if (now - this.lastSweepAt < this.sweepIntervalMs) return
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
