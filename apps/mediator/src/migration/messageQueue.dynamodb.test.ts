import { randomUUID } from 'node:crypto'
import { AgentContext, ConsoleLogger, DependencyManager, EventEmitter, LogLevel, verkeyToDidKey } from '@credo-ts/core'
import { DidCommTransportQueueDynamoDb } from '@credo-ts/didcomm-transport-queue-dynamodb'
import { beforeAll, describe, expect, it } from 'vitest'
import { QueueTransportMessageQueue } from './messageQueue.js'
import { packedMessageFor, randomVerkey } from './testUtils.js'

// Runs against DynamoDB Local on port 8000, like the DynamoDB queue's own tests (see the quality workflow).
const agentContext = new AgentContext({ contextCorrelationId: 'test', dependencyManager: new DependencyManager() })
agentContext.dependencyManager.registerInstance(EventEmitter, { emit: () => {} } as unknown as EventEmitter)

describe('QueueTransportMessageQueue on DynamoDB', () => {
  let repository: DidCommTransportQueueDynamoDb

  beforeAll(async () => {
    repository = await DidCommTransportQueueDynamoDb.initialize({
      logger: new ConsoleLogger(LogLevel.off),
      region: 'local',
      credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
    })
  })

  async function queueTwoMigratedMessages() {
    const queue = new QueueTransportMessageQueue(repository, agentContext)
    const connectionId = randomUUID()
    const key = randomVerkey()
    const recipientDid = verkeyToDidKey(key)
    const older = packedMessageFor([key])
    const newer = packedMessageFor([key, randomVerkey()])

    // Stored newest first, as a store scan may return them; each keeps the time mediator A received it.
    await queue.add(
      { id: 'b', connectionId, recipientDids: [recipientDid], receivedAt: new Date('2026-07-01T09:00:00.000Z') },
      newer
    )
    await queue.add(
      { id: 'a', connectionId, recipientDids: [recipientDid], receivedAt: new Date('2026-07-01T08:00:00.000Z') },
      older
    )
    return { queue, connectionId, recipientDid, older, newer }
  }

  it('makes migrated messages, received before the cutover, available to pickup by recipient, oldest first', async () => {
    const { queue, connectionId, recipientDid, older, newer } = await queueTwoMigratedMessages()

    expect(await queue.availableCount(connectionId)).toBe(2)
    const taken = await repository.takeFromQueue(agentContext, { connectionId, recipientDid, limit: 10 })
    expect(taken.map((message) => message.encryptedMessage)).toEqual([older, newer])
  })

  it('makes migrated messages available to pickup by connection, oldest first', async () => {
    const { connectionId, older, newer } = await queueTwoMigratedMessages()

    const taken = await repository.takeFromQueue(agentContext, { connectionId, limit: 10 })
    expect(taken.map((message) => message.encryptedMessage)).toEqual([older, newer])
  })
})
