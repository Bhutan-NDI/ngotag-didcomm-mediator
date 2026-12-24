import { DidCommMessageForwardingStrategy } from '@credo-ts/didcomm'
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
    config: { logger: { info: vi.fn() } },
    events: { on: (type: string, listener: (event: unknown) => Promise<void>) => listeners.set(type, listener) },
  } as unknown as MediatorAgent

  beforeEach(() => {
    listeners.clear()
    sendNotification.mockClear()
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
