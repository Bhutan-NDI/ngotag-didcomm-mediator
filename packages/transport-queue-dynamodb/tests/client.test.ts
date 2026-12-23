import { randomUUID } from 'node:crypto'
import { DynamoDBClient, PutItemCommand } from '@aws-sdk/client-dynamodb'
import { marshall } from '@aws-sdk/util-dynamodb'
import { ConsoleLogger, LogLevel } from '@credo-ts/core'
import { DidCommEncryptedMessage } from '@credo-ts/didcomm'
import { beforeAll, expect, suite, test, vi } from 'vitest'
import { DynamoDbClientRepository } from '../src/client.js'

// Random per run, so rows and enqueue idempotency tokens left by earlier runs cannot leak into these tests.
const connectionId = randomUUID()
const recipientDids = ['did:key:123', 'did:jwk:123', 'did:peer:3abba']
const encryptedMessage: DidCommEncryptedMessage = {
  ciphertext: 'ciphertext',
  iv: 'iv',
  protected: 'protected',
  tag: 'tag',
}

// Long enough that the next test still sees the previous test's claim, even on a slow run.
const CLAIM_TTL_MS = 1000

suite('dynamodb client', () => {
  let client: DynamoDbClientRepository

  beforeAll(async () => {
    client = await DynamoDbClientRepository.initialize({
      logger: new ConsoleLogger(LogLevel.off),
      region: 'local',
      credentials: {
        accessKeyId: 'local',
        secretAccessKey: 'local',
      },
      // Short enough that a message taken without deleteMessages becomes available again within one test.
      claimTtlMs: CLAIM_TTL_MS,
    })
  })

  test('initialize', async () => {
    expect(client).toBeDefined()
  })

  test('add a message', async () => {
    const timestamp = new Date()
    const id = await client.addMessage({
      connectionId: connectionId,
      receivedAt: timestamp,
      encryptedMessage,
      recipientDids: recipientDids,
    })

    expect(id.startsWith(timestamp.getTime().toString())).toBeTruthy()
  })

  test('does not log every queue read and write', async () => {
    const logger = new ConsoleLogger(LogLevel.off)
    const info = vi.spyOn(logger, 'info')
    const loggedClient = await DynamoDbClientRepository.initialize({
      logger,
      region: 'local',
      credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
    })
    const otherConnectionId = randomUUID()

    await loggedClient.addMessage({
      connectionId: otherConnectionId,
      receivedAt: new Date(),
      encryptedMessage,
      recipientDids,
    })
    expect(await loggedClient.getMessageCount(otherConnectionId)).toBe(1)
    expect(info).not.toHaveBeenCalled()
  })

  test('get count', async () => {
    const count = await client.getMessageCount(connectionId)
    expect(count).toBeGreaterThanOrEqual(1)
  })

  test('get a message', async () => {
    const messages = await client.getMessages({
      connectionId: connectionId,
      limit: 1,
    })

    expect(messages.length).toStrictEqual(1)

    const [message] = messages

    expect(message.connectionId).toStrictEqual(connectionId)
    expect(message.receivedAt).toBeInstanceOf(Date)
    expect(message.encryptedMessage).toEqual(encryptedMessage)
    expect(message.recipientDids).toEqual(recipientDids)
  })

  test('get a message and filter on recipient did', async () => {
    // The previous test claimed the only message without acknowledging it. Until the claim lapses it is not
    // delivered again.
    expect(await client.getMessages({ connectionId, limit: 1, recipientDid: recipientDids[0] })).toEqual([])
    await new Promise((resolve) => setTimeout(resolve, CLAIM_TTL_MS + 50))

    const messages = await client.getMessages({
      connectionId: connectionId,
      limit: 1,
      recipientDid: recipientDids[0],
    })

    expect(messages.length).toStrictEqual(1)

    const [message] = messages

    expect(message.connectionId).toStrictEqual(connectionId)
    expect(message.receivedAt).toBeInstanceOf(Date)
    expect(message.encryptedMessage).toEqual(encryptedMessage)
    expect(message.recipientDids).toEqual(recipientDids)
  })

  test('round-trips W3C trace context in the queue sidecar', async () => {
    const telemetryConnectionId = randomUUID()
    const telemetry = {
      traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
      tracestate: 'vendor=value',
    }
    const id = await client.addMessage({
      connectionId: telemetryConnectionId,
      encryptedMessage,
      recipientDids,
      telemetry,
    })

    try {
      const [message] = await client.getMessages({ connectionId: telemetryConnectionId, limit: 1 })
      expect(message.telemetry).toEqual(telemetry)
    } finally {
      await client.removeMessages({ connectionId: telemetryConnectionId, messageIds: [id] })
    }
  })

  test('get message and remove a message', async () => {
    // Its own connection: the shared one still holds the previous test's claim, which pickup v1 must respect.
    const removeConnectionId = randomUUID()
    await client.addMessage({ connectionId: removeConnectionId, encryptedMessage, recipientDids })
    const count = await client.getMessageCount(removeConnectionId)

    await client.getMessages({
      connectionId: removeConnectionId,
      deleteMessages: true,
    })

    const countAfterDelete = await client.getMessageCount(removeConnectionId)

    expect(count).toBeGreaterThan(countAfterDelete)
  })

  test('add and explicit delete', async () => {
    const id = await client.addMessage({
      connectionId,
      encryptedMessage,
      receivedAt: new Date(),
      recipientDids,
    })

    const count = await client.getMessageCount(connectionId)

    await client.removeMessages({ connectionId: connectionId, messageIds: [id] })

    const countAfterDelete = await client.getMessageCount(connectionId)

    expect(count - countAfterDelete).toStrictEqual(1)
  })

  test('add and delete bunch of messages', async () => {
    const newConnectionId = randomUUID()
    const requests: Array<Promise<string>> = []
    for (let i = 0; i < 100; i++) {
      requests.push(
        client.addMessage({
          connectionId: newConnectionId,
          recipientDids,
          encryptedMessage,
          receivedAt: new Date(i),
        })
      )
    }

    const ids = await Promise.all(requests)

    const count = await client.getMessageCount(newConnectionId)
    expect(count).toStrictEqual(100)

    await client.removeMessages({
      connectionId: newConnectionId,
      messageIds: ids,
    })

    const countAfterDelete = await client.getMessageCount(newConnectionId)
    expect(countAfterDelete).toStrictEqual(0)
  })

  test('counts messages across DynamoDB query pages', async () => {
    const newConnectionId = randomUUID()
    const largeEncryptedMessage = {
      ...encryptedMessage,
      ciphertext: 'x'.repeat(300_000),
    }
    const ids = await Promise.all(
      [0, 1, 2, 3].map((index) =>
        client.addMessage({
          connectionId: newConnectionId,
          recipientDids,
          encryptedMessage: largeEncryptedMessage,
          receivedAt: new Date(index * 1000),
        })
      )
    )

    expect(await client.getMessageCount(newConnectionId)).toStrictEqual(4)
    expect(await client.getMessageCount(newConnectionId, recipientDids[0])).toStrictEqual(4)
    expect(await client.getMessageCount(newConnectionId, 'did:key:missing')).toStrictEqual(0)

    await client.removeMessages({ connectionId: newConnectionId, messageIds: ids })
  })

  test('counts and takes the same recipient messages', async () => {
    const newConnectionId = randomUUID()
    const otherRecipientDid = 'did:key:other'
    const targetRecipientDid = 'did:key:target'
    const otherMessageIds = await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        client.addMessage({
          connectionId: newConnectionId,
          recipientDids: [otherRecipientDid],
          encryptedMessage,
          receivedAt: new Date(index),
        })
      )
    )
    const targetMessageIds = await Promise.all(
      Array.from({ length: 5 }, (_, index) =>
        client.addMessage({
          connectionId: newConnectionId,
          recipientDids: [targetRecipientDid],
          encryptedMessage,
          receivedAt: new Date(1000 + index),
        })
      )
    )

    expect(await client.getMessageCount(newConnectionId, targetRecipientDid, 10)).toStrictEqual(5)

    const messages = await client.getMessages({
      connectionId: newConnectionId,
      recipientDid: targetRecipientDid,
      limit: 5,
    })
    expect(messages.map((message) => message.id)).toStrictEqual(targetMessageIds)

    await client.removeMessages({
      connectionId: newConnectionId,
      messageIds: [...otherMessageIds, ...targetMessageIds],
    })
  })

  test('validate sorting', async () => {
    // Its own connection, so messages left claimed by earlier tests cannot interleave.
    const connectionId = randomUUID()
    const now = new Date()
    const oneHourInThePast = new Date()
    oneHourInThePast.setHours(oneHourInThePast.getHours() - 1)
    const oneHourInTheFuture = new Date()
    oneHourInTheFuture.setHours(oneHourInTheFuture.getHours() + 1)

    const oneHourInThePastMessageId = await client.addMessage({
      receivedAt: oneHourInThePast,
      connectionId,
      encryptedMessage,
      recipientDids,
    })

    const nowMessageId = await client.addMessage({
      receivedAt: now,
      connectionId,
      encryptedMessage,
      recipientDids,
    })

    const oneHourInTheFutureMessageId = await client.addMessage({
      receivedAt: oneHourInTheFuture,
      connectionId,
      encryptedMessage,
      recipientDids,
    })

    const messages = await client.getMessages({ connectionId, limit: 3, deleteMessages: true })

    expect(messages[0].id).toStrictEqual(oneHourInThePastMessageId)
    expect(messages[1].id).toStrictEqual(nowMessageId)
    expect(messages[2].id).toStrictEqual(oneHourInTheFutureMessageId)
  })

  test('keeps every message received in the same millisecond', async () => {
    const otherConnectionId = randomUUID()
    const receivedAt = new Date()
    for (let index = 0; index < 200; index++) {
      await client.addMessage({ connectionId: otherConnectionId, receivedAt, encryptedMessage, recipientDids })
    }

    expect(await client.getMessageCount(otherConnectionId)).toBe(200)
  })

  test('refuses an id another message already has, and keeps that message', async () => {
    const otherConnectionId = randomUUID()
    const receivedAt = new Date()
    const messageId = client.createMessageId(receivedAt)
    // Written directly, so DynamoDB does not recognise the second write by its idempotency token, as after 10 minutes.
    const dynamodb = new DynamoDBClient({
      region: 'local',
      credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
    })
    const existing = { connectionId: otherConnectionId, messageId: Number(messageId), encryptedMessage, recipientDids }
    await dynamodb.send(
      new PutItemCommand({
        TableName: 'queued_messages',
        Item: marshall({ ...existing, receivedAt: receivedAt.getTime() }),
      })
    )

    await expect(
      client.addMessage({
        connectionId: otherConnectionId,
        messageId,
        receivedAt,
        encryptedMessage: { ...encryptedMessage, ciphertext: 'another' },
        recipientDids,
      })
    ).rejects.toThrow()
    const messages = await client.getMessages({ connectionId: otherConnectionId, limit: 10 })
    expect(messages.map((message) => message.encryptedMessage)).toEqual([encryptedMessage])
  })
})
