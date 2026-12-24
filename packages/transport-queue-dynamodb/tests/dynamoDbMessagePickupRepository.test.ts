import { randomUUID } from 'node:crypto'
import { AgentContext, ConsoleLogger, DependencyManager, EventEmitter, LogLevel } from '@credo-ts/core'
import { beforeAll, expect, suite, test } from 'vitest'
import { DidCommTransportQueueDynamoDb } from '../src/index.js'

const agentContext = new AgentContext({
  contextCorrelationId: 'test',
  dependencyManager: new DependencyManager(),
})

const emitted: unknown[] = []
agentContext.dependencyManager.registerInstance(EventEmitter, {
  emit: (_context: AgentContext, event: unknown) => emitted.push(event),
} as unknown as EventEmitter)

suite('dynamoDbMessagePickupRepository', () => {
  let repository: DidCommTransportQueueDynamoDb
  const connectionId = randomUUID()
  let messageId: string

  beforeAll(async () => {
    repository = await DidCommTransportQueueDynamoDb.initialize({
      logger: new ConsoleLogger(LogLevel.off),
      region: 'local',
      credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
    })
  })

  test('instantiate', async () => {
    expect(repository).toBeDefined()
  })

  test('add message', async () => {
    messageId = await repository.addMessage(agentContext, {
      connectionId,
      payload: { ciphertext: 'a', iv: 'a', protected: 'a', tag: 'a' },
      recipientDids: ['did:web:example.org'],
    })
  })

  test('announces a written message as queued, unless asked not to', async () => {
    const quietConnectionId = randomUUID()
    emitted.length = 0
    await repository.addMessage(agentContext, {
      connectionId: quietConnectionId,
      payload: { ciphertext: 'q', iv: 'q', protected: 'q', tag: 'q' },
      recipientDids: ['did:web:example.org'],
      announce: false,
    })
    expect(emitted).toEqual([])

    await repository.addMessage(agentContext, {
      connectionId: quietConnectionId,
      payload: { ciphertext: 'q', iv: 'q', protected: 'q', tag: 'q' },
      recipientDids: ['did:web:example.org'],
    })
    expect(emitted).toEqual([{ type: 'DidCommMessageQueued', payload: { connectionId: quietConnectionId } }])
  })

  test('count available messages', async () => {
    const count = await repository.getAvailableMessageCount(agentContext, { connectionId })

    expect(count).toStrictEqual(1)
  })

  test('get all messages', async () => {
    const messages = await repository.takeFromQueue(agentContext, { connectionId })
    const count = await repository.getAvailableMessageCount(agentContext, { connectionId })

    expect(messages.length).toStrictEqual(1)
    // The taken message is claimed until acknowledged, so it is no longer available.
    expect(count).toStrictEqual(0)
  })

  test('delete message', async () => {
    await repository.removeMessages(agentContext, { connectionId, messageIds: [messageId] })

    const count = await repository.getAvailableMessageCount(agentContext, { connectionId })

    expect(count).toStrictEqual(0)
  })
})
