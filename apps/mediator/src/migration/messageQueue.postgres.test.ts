import { randomUUID } from 'node:crypto'
import { AskarModule } from '@credo-ts/askar'
import { Agent, ConsoleLogger, LogLevel, verkeyToDidKey } from '@credo-ts/core'
import { DidCommTransportQueuePostgres } from '@credo-ts/didcomm-transport-queue-postgres'
import { agentDependencies } from '@credo-ts/node'
import { askar } from '@openwallet-foundation/askar-nodejs'
import { Client } from 'pg'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { QueueTransportMessageQueue } from './messageQueue.js'
import { packedMessageFor, randomVerkey } from './testUtils.js'

// Runs against Postgres on localhost:5432 (user and password 'postgres'), as in docker-compose.yml and the quality
// workflow. Each run uses a database of its own, dropped afterwards.
const postgres = { host: 'localhost', user: 'postgres', password: 'postgres' }
const databaseName = `migration_queue_${randomUUID().replace(/-/g, '')}`

describe('QueueTransportMessageQueue on Postgres', () => {
  let agent: Agent
  let repository: DidCommTransportQueuePostgres

  beforeAll(async () => {
    // The queue only needs an agent for its events and context; an in-memory store provides the storage it requires.
    agent = new Agent({
      dependencies: agentDependencies,
      config: { logger: new ConsoleLogger(LogLevel.off) },
      modules: {
        askar: new AskarModule({
          askar,
          store: {
            id: databaseName,
            key: askar.storeGenerateRawKey({}),
            keyDerivationMethod: 'raw',
            database: { type: 'sqlite', config: { inMemory: true } },
          },
        }),
      },
    })
    await agent.initialize()
    repository = new DidCommTransportQueuePostgres({
      logger: new ConsoleLogger(LogLevel.off),
      postgresHost: postgres.host,
      postgresUser: postgres.user,
      postgresPassword: postgres.password,
      postgresDatabaseName: databaseName,
    })
    await repository.initialize(agent)
  })

  afterAll(async () => {
    await repository?.shutdown(agent.context)
    await agent?.shutdown()
    const admin = new Client(postgres)
    await admin.connect()
    await admin.query(`DROP DATABASE IF EXISTS ${databaseName}`)
    await admin.end()
  })

  const olderReceivedAt = new Date('2026-07-01T08:00:00.000Z')
  const newerReceivedAt = new Date('2026-07-01T09:00:00.000Z')

  async function queueTwoMigratedMessages() {
    const queue = new QueueTransportMessageQueue(repository, agent.context)
    const connectionId = randomUUID()
    const key = randomVerkey()
    const recipientDid = verkeyToDidKey(key)
    const older = packedMessageFor([key])
    const newer = packedMessageFor([key, randomVerkey()])

    // Stored newest first, as a store scan may return them; each keeps the time mediator A received it.
    await queue.add({ id: 'b', connectionId, recipientDids: [recipientDid], receivedAt: newerReceivedAt }, newer)
    await queue.add({ id: 'a', connectionId, recipientDids: [recipientDid], receivedAt: olderReceivedAt }, older)
    return { queue, connectionId, recipientDid, older, newer }
  }

  it('makes migrated messages available to pickup by recipient, oldest first, with the time A received them', async () => {
    const { queue, connectionId, recipientDid, older, newer } = await queueTwoMigratedMessages()

    expect(await queue.availableCount(connectionId)).toBe(2)
    const taken = await repository.takeFromQueue(agent.context, { connectionId, recipientDid, limit: 10 })
    expect(taken.map((message) => message.encryptedMessage)).toEqual([older, newer])
    expect(taken.map((message) => message.receivedAt?.toISOString())).toEqual([
      olderReceivedAt.toISOString(),
      newerReceivedAt.toISOString(),
    ])
  })

  it('makes migrated messages available to pickup by connection, oldest first, with the time A received them', async () => {
    const { connectionId, older, newer } = await queueTwoMigratedMessages()

    const taken = await repository.takeFromQueue(agent.context, { connectionId, limit: 10, deleteMessages: true })
    expect(taken.map((message) => message.encryptedMessage)).toEqual([older, newer])
    expect(taken.map((message) => message.receivedAt?.toISOString())).toEqual([
      olderReceivedAt.toISOString(),
      newerReceivedAt.toISOString(),
    ])
  })
})
