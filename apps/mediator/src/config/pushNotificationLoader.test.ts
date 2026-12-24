import { DidCommMessageForwardingStrategy } from '@credo-ts/didcomm'
import { PostgresMessageQueuedEventType } from '@credo-ts/didcomm-transport-queue-postgres'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import type { MediatorAgent } from '../agent.js'
import { MediatorEventTypes } from '../events.js'

const config = vi.hoisted(() => ({
  pushNotifications: {} as { webhookUrl?: string; firebase?: object },
  messagePickup: {
    forwardingStrategy: 'QueueAndLiveModeDelivery',
    storage: { type: 'dynamodb' },
    multiInstanceDelivery: { type: 'none' },
  },
}))
const sendNotification = vi.hoisted(() => vi.fn())
vi.mock('../config.js', () => ({ config }))
vi.mock('../push-notifications/sendNotification.js', () => ({ sendNotification }))

const { loadPushNotificationSender } = await import('./pushNotificationLoader.js')

describe('loadPushNotificationSender', () => {
  const listeners = new Map<string, (event: unknown) => Promise<void>>()
  const agent = {
    context: {},
    config: { logger: { info: vi.fn(), error: vi.fn() } },
    events: { on: (type: string, listener: (event: unknown) => Promise<void>) => listeners.set(type, listener) },
  } as unknown as MediatorAgent

  beforeEach(() => {
    listeners.clear()
    sendNotification.mockReset()
    config.messagePickup.storage.type = 'dynamodb'
    config.messagePickup.forwardingStrategy = DidCommMessageForwardingStrategy.QueueAndLiveModeDelivery
    config.messagePickup.multiInstanceDelivery.type = 'none'
  })

  it.each([
    ['only a webhook', { webhookUrl: 'http://localhost/notification' }],
    ['only Firebase', { firebase: { projects: [] } }],
  ])('sends a notification for a queued message with %s configured', async (_, pushNotifications) => {
    config.pushNotifications = pushNotifications

    await loadPushNotificationSender(agent)
    await listeners.get(MediatorEventTypes.DidCommMessageQueued)?.({ payload: { connectionId: 'connection-1' } })

    expect(sendNotification).toHaveBeenCalledExactlyOnceWith(agent.context, 'connection-1')
  })

  // Credo's event emitter ignores the listener's promise, so a rejection would stop the process.
  it.each([
    ['dynamodb', MediatorEventTypes.DidCommMessageQueued, { connectionId: 'connection-1' }],
    ['postgres', PostgresMessageQueuedEventType, { message: { connectionId: 'connection-1' } }],
  ])('logs a failed notification instead of rejecting with %s storage', async (storage, eventType, payload) => {
    config.pushNotifications = { webhookUrl: 'http://localhost/notification' }
    config.messagePickup.storage.type = storage
    const error = new Error('device token lookup failed')
    sendNotification.mockRejectedValue(error)

    await loadPushNotificationSender(agent)
    await expect(listeners.get(eventType)?.({ payload })).resolves.toBeUndefined()

    expect(sendNotification).toHaveBeenCalledExactlyOnceWith(agent.context, 'connection-1')
    expect(agent.config.logger.error).toHaveBeenCalledWith(expect.any(String), { connectionId: 'connection-1', error })
  })

  it('does not listen when no push channel is configured', async () => {
    config.pushNotifications = {}

    await loadPushNotificationSender(agent)

    expect(listeners.size).toBe(0)
  })

  it('leaves notifications to multi-instance delivery, so none is sent twice', async () => {
    config.pushNotifications = { webhookUrl: 'http://localhost/notification' }
    config.messagePickup.multiInstanceDelivery.type = 'redis'

    await loadPushNotificationSender(agent)

    expect(listeners.size).toBe(0)
  })
})
