import type { AgentContext, EventEmitter, Logger } from '@credo-ts/core'
import {
  type DidCommMessagePickupApi,
  DidCommMessagePickupEventTypes,
  type DidCommMessagePickupLiveSessionSavedEvent,
  DidCommMessagePickupSessionRole,
  type MessagePickupLiveSessionRemovedEvent,
} from '@credo-ts/didcomm'

import { type DidcommMessageQueuedEvent, MediatorEventTypes } from '../events.js'
import type { ClaimTrackingQueueTransportRepository } from './ClaimTrackingQueueTransportRepository.js'

/**
 * How long a connection whose session closed with unacknowledged messages may take to open a new live session here
 * before those messages are routed or notified like any queued message. STAGE, 14-21 Dec 2026: of 988 reconnects
 * after a session closed, 157 came within 1 s and the same 157 within 2 s (172 within 5 s), so a wallet that comes
 * straight back does so well inside 2 s; the rest stay away for minutes (median 101 s).
 */
export const RECONNECT_GRACE_MS = 2_000

/** How long a release is remembered for a connection that has not opened a new live session here. */
const PENDING_RELEASE_TTL_MS = 60_000

interface PendingRelease {
  released: Promise<number>
  expiry: NodeJS.Timeout
  grace?: NodeJS.Timeout
}

/**
 * When a live pickup session closes (its socket closed, or the wallet opened a new one), the messages pushed on it
 * that the wallet never acknowledged are still claimed for the whole claim TTL. The wallet's reconnect starts with
 * a status request and a pickup, which skip claimed messages, and live mode then waits for the next forward, so
 * such a message would wait for the claim to lapse and for some later trigger.
 *
 * This gives those claims back as soon as the session closes, and delivers the messages when the connection's next
 * live session opens on this instance. If none opens within the reconnect grace, it hands them to the same path a
 * newly queued message takes (another instance's live session, or a push notification).
 *
 * Returns a stop function.
 */
export function wireLiveSessionClaimRelease({
  agentContext,
  events,
  messagePickup,
  queue,
  logger,
  reconnectGraceMs = RECONNECT_GRACE_MS,
}: {
  agentContext: AgentContext
  events: EventEmitter
  messagePickup: Pick<DidCommMessagePickupApi, 'deliverMessagesFromQueue'>
  queue: Pick<ClaimTrackingQueueTransportRepository, 'releaseHeldClaims' | 'releasesClaims'>
  logger: Logger
  reconnectGraceMs?: number
}): () => void {
  if (!queue.releasesClaims) return () => {}

  const pending = new Map<string, PendingRelease>()

  const forget = (connectionId: string, entry: PendingRelease) => {
    if (pending.get(connectionId) !== entry) return
    clearTimeout(entry.expiry)
    clearTimeout(entry.grace)
    pending.delete(connectionId)
  }

  const routeOrNotify = (connectionId: string) => {
    // The same event a newly queued message raises: Redis delivery routes it to the instance holding a live
    // session for the connection or sends a push notification; without Redis, the push notification sender
    // (when configured) notifies.
    events.emit<DidcommMessageQueuedEvent>(agentContext, {
      type: MediatorEventTypes.DidCommMessageQueued,
      payload: { connectionId },
    })
  }

  const onSessionRemoved = (event: MessagePickupLiveSessionRemovedEvent) => {
    const { session } = event.payload
    if (session.role !== DidCommMessagePickupSessionRole.MessageHolder) return

    const { connectionId } = session
    const previous = pending.get(connectionId)
    if (previous) forget(connectionId, previous)

    const released = queue.releaseHeldClaims(agentContext, connectionId, Date.now()).catch((error: unknown) => {
      logger.warn('Unable to release the claims of a closed live session; they lapse after the claim TTL', {
        connectionId,
        error,
      })
      return 0
    })
    const entry: PendingRelease = {
      released,
      expiry: setTimeout(() => forget(connectionId, entry), PENDING_RELEASE_TTL_MS),
    }
    entry.expiry.unref?.()
    pending.set(connectionId, entry)

    void released.then((count) => {
      if (pending.get(connectionId) !== entry) return
      if (count === 0) {
        forget(connectionId, entry)
        return
      }
      logger.debug('Released the claims of a closed live session', { connectionId, count })
      entry.grace = setTimeout(() => {
        // Still no live session here: route or notify, but keep the entry so a late live session still delivers.
        if (pending.get(connectionId) === entry) routeOrNotify(connectionId)
      }, reconnectGraceMs)
      entry.grace.unref?.()
    })
  }

  const onSessionSaved = async (event: DidCommMessagePickupLiveSessionSavedEvent) => {
    const { session } = event.payload
    if (session.role !== DidCommMessagePickupSessionRole.MessageHolder) return

    const entry = pending.get(session.connectionId)
    if (!entry) return
    forget(session.connectionId, entry)

    try {
      if ((await entry.released) === 0) return
      // The wallet's reconnect pickup may have run before the release finished, so push what was released.
      await messagePickup.deliverMessagesFromQueue({ pickupSessionId: session.id })
    } catch (error) {
      // Still queued and unclaimed, so the next pickup or forward delivers it.
      logger.warn('Unable to deliver released messages to the new live session', {
        connectionId: session.connectionId,
        error,
      })
    }
  }

  events.on<MessagePickupLiveSessionRemovedEvent>(DidCommMessagePickupEventTypes.LiveSessionRemoved, onSessionRemoved)
  events.on<DidCommMessagePickupLiveSessionSavedEvent>(DidCommMessagePickupEventTypes.LiveSessionSaved, onSessionSaved)

  return () => {
    events.off(DidCommMessagePickupEventTypes.LiveSessionRemoved, onSessionRemoved)
    events.off(DidCommMessagePickupEventTypes.LiveSessionSaved, onSessionSaved)
    for (const [connectionId, entry] of pending) forget(connectionId, entry)
  }
}
