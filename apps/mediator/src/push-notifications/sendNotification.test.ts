import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import type { AgentContext } from '@credo-ts/core'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const pushNotifications: { webhookUrl?: string; webhookClientCode?: string } = {}
vi.mock('../config.js', () => ({ config: { pushNotifications } }))

const { sendNotification } = await import('./sendNotification.js')

describe('sendNotification to the webhook', () => {
  let server: Server
  let received: Array<Record<string, unknown>>
  const logger = { debug: vi.fn(), info: vi.fn(), error: vi.fn() }

  const contextWithToken = (deviceToken: string | null | undefined) =>
    ({
      config: { logger },
      resolve: () => ({ findSingleByQuery: async () => (deviceToken === undefined ? null : { deviceToken }) }),
    }) as unknown as AgentContext

  beforeEach(async () => {
    vi.clearAllMocks()
    received = []
    // A receiver that, like ours, refuses a missing or empty field.
    server = createServer((request, response) => {
      let body = ''
      request.on('data', (chunk) => {
        body += chunk
      })
      request.on('end', () => {
        const payload = JSON.parse(body)
        received.push(payload)
        const complete = ['fcmToken', 'messageType', 'clientCode'].every(
          (field) => typeof payload[field] === 'string' && payload[field].trim() !== ''
        )
        response.writeHead(complete ? 201 : 400).end()
      })
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    pushNotifications.webhookUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/notification`
    pushNotifications.webhookClientCode = 'client-1'
  })

  afterEach(() => new Promise<void>((resolve) => server.close(() => resolve())))

  it('sends every field the receiver requires', async () => {
    await sendNotification(contextWithToken('token-1'), 'connection-1')

    expect(received).toEqual([
      { connectionId: 'connection-1', fcmToken: 'token-1', messageType: 'default', clientCode: 'client-1' },
    ])
    expect(logger.info).toHaveBeenCalledWith('Notification sent successfully')
    expect(logger.error).not.toHaveBeenCalled()
  })

  it.each([
    ['the wallet never registered a device', undefined],
    ['the wallet turned notifications off', ''],
    ['the token was cleared', null],
  ])('does not call the webhook when %s', async (_, deviceToken) => {
    await sendNotification(contextWithToken(deviceToken), 'connection-1')

    expect(received).toEqual([])
    expect(logger.error).not.toHaveBeenCalled()
  })

  it('leaves the client code out when none is configured, and logs the refusal', async () => {
    pushNotifications.webhookClientCode = undefined

    await sendNotification(contextWithToken('token-1'), 'connection-1')

    expect(received[0]).not.toHaveProperty('clientCode')
    expect(logger.error).toHaveBeenCalledWith('Error sending notification', expect.anything())
  })
})
