import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { AskarModule } from '@credo-ts/askar'
import {
  Agent,
  BaseRecord,
  DidDocumentRole,
  DidRecord,
  InjectionSymbols,
  type StorageService,
  utils,
  verkeyToDidKey,
} from '@credo-ts/core'
import {
  DidCommConnectionRecord,
  DidCommDidExchangeRole,
  DidCommDidExchangeState,
  type DidCommEncryptedMessage,
  DidCommMediationRecord,
  DidCommMediationRole,
  DidCommMediationState,
} from '@credo-ts/didcomm'
import { DidCommPushNotificationsFcmRecord } from '@credo-ts/didcomm-push-notifications'
import { DrizzleStorageModule } from '@credo-ts/drizzle-storage'
import { didcommBundle } from '@credo-ts/drizzle-storage/didcomm'
import { agentDependencies } from '@credo-ts/node'
import { createClient } from '@libsql/client'
import { askar } from '@openwallet-foundation/askar-nodejs'
import { drizzle as drizzleSqlite } from 'drizzle-orm/libsql'
import { migrate as migrateSqlite } from 'drizzle-orm/libsql/migrator'
import { drizzle as drizzlePostgres } from 'drizzle-orm/node-postgres'
import { migrate as migratePostgres } from 'drizzle-orm/node-postgres/migrator'
import { Client, Pool } from 'pg'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { mediatorBundle } from '../drizzle/bundle.js'
import { MessageRecord } from '../storage/MessageRecord.js'
import { AskarToDrizzleMigrator, MigrationFailedError } from './AskarToDrizzleMigrator.js'
import { AskarRecordSource } from './askarSource.js'
import { DrizzleTarget } from './drizzleTarget.js'
import { MigrationExclusions } from './exclusions.js'
import type { MigrationMessageQueue } from './messageQueue.js'
import { MigrationLedger } from './migrationLedger.js'
import type { PlannedMessage } from './plan.js'
import { packedMessageFor, randomVerkey } from './testUtils.js'

/** A record type the target has no table for, like one a mediator plugin once stored. */
class LegacyRecord extends BaseRecord {
  public static readonly type = 'LegacyRecord'
  public readonly type = LegacyRecord.type

  public constructor() {
    super()
    this.id = utils.uuid()
  }

  public getTags() {
    return this._tags
  }
}

class FakeQueue implements MigrationMessageQueue {
  public readonly added: Array<{ message: PlannedMessage; payload: DidCommEncryptedMessage }> = []
  public failOnCall?: number

  public async add(message: PlannedMessage, payload: DidCommEncryptedMessage) {
    if (this.failOnCall !== undefined && this.added.length + 1 === this.failOnCall) throw new Error('queue down')
    this.added.push({ message, payload })
  }

  public async availableCount(connectionId: string) {
    return this.added.filter(({ message }) => message.connectionId === connectionId).length
  }
}

const silentLogger = new (class {
  public logLevel = 0
  public test() {}
  public trace() {}
  public debug() {}
  public info() {}
  public warn() {}
  public error() {}
  public fatal() {}
})()

const drizzleStorageRoot = path.join(
  path.dirname(new URL(import.meta.resolve('@credo-ts/drizzle-storage')).pathname),
  '..',
  'migrations'
)
const mediatorMigrations = path.join(import.meta.dirname, '..', '..', 'migrations')

// The Postgres runs need Postgres on localhost:5432 (user and password 'postgres'), as in docker-compose.yml and the
// quality workflow. Each test gets databases of its own, dropped afterwards.
const postgres = { host: 'localhost', port: 5432, user: 'postgres', password: 'postgres' }

async function onPostgres(statement: string) {
  const admin = new Client(postgres)
  await admin.connect()
  try {
    await admin.query(statement)
  } finally {
    await admin.end()
  }
}

/**
 * Where the old store and the target live. 'sqlite' keeps both in files; 'postgres' is how QA, Stage and production
 * run: the Askar store and the Drizzle database on Postgres.
 */
type Dialect = 'sqlite' | 'postgres'

function migrationFolders(dialect: Dialect) {
  return [
    ['core', path.join(drizzleStorageRoot, 'core', dialect)],
    ['didcomm', path.join(drizzleStorageRoot, 'didcomm', dialect)],
    ['mediator', path.join(mediatorMigrations, dialect)],
  ]
}

describe.each<Dialect>(['sqlite', 'postgres'])('AskarToDrizzleMigrator (%s)', (dialect) => {
  let directory: string
  let askarAgent: Agent
  let drizzleAgent: Agent
  let queue: FakeQueue
  let fixture: Awaited<ReturnType<typeof seedAskarStore>>
  let databases: string[]
  let pool: Pool | undefined

  beforeEach(async () => {
    directory = mkdtempSync(path.join(tmpdir(), 'askar-drizzle-migration-'))
    const suffix = randomUUID().replace(/-/g, '')
    const sourceName = `migration_source_${suffix}`
    const targetName = `migration_target_${suffix}`
    databases = dialect === 'postgres' ? [sourceName, targetName] : []

    askarAgent = new Agent({
      dependencies: agentDependencies,
      config: { logger: silentLogger },
      modules: {
        askar: new AskarModule({
          askar,
          store: {
            id: dialect === 'postgres' ? sourceName : 'mediator',
            key: askar.storeGenerateRawKey({}),
            keyDerivationMethod: 'raw',
            database:
              dialect === 'postgres'
                ? {
                    type: 'postgres',
                    config: { host: `${postgres.host}:${postgres.port}` },
                    credentials: {
                      account: postgres.user,
                      password: postgres.password,
                      adminAccount: postgres.user,
                      adminPassword: postgres.password,
                    },
                  }
                : { type: 'sqlite', config: { inMemory: true } },
          },
          enableStorage: true,
          enableKms: true,
        }),
      },
    })
    await askarAgent.initialize()

    let database: ReturnType<typeof drizzleSqlite> | ReturnType<typeof drizzlePostgres>
    if (dialect === 'postgres') {
      await onPostgres(`CREATE DATABASE ${targetName}`)
      pool = new Pool({ ...postgres, database: targetName })
      const postgresDatabase = drizzlePostgres(pool)
      for (const [name, folder] of migrationFolders(dialect)) {
        await migratePostgres(postgresDatabase, {
          migrationsFolder: folder,
          migrationsTable: `__drizzle_migrations_${name}`,
        })
      }
      database = postgresDatabase
    } else {
      const client = createClient({ url: `file:${path.join(directory, 'target.db')}` })
      await client.execute('PRAGMA foreign_keys = ON')
      const sqliteDatabase = drizzleSqlite(client)
      for (const [name, folder] of migrationFolders(dialect)) {
        await migrateSqlite(sqliteDatabase, {
          migrationsFolder: folder,
          migrationsTable: `__drizzle_migrations_${name}`,
        })
      }
      database = sqliteDatabase
    }

    const drizzleModule = new DrizzleStorageModule({ database, bundles: [didcommBundle, mediatorBundle] })
    drizzleAgent = new Agent({
      dependencies: agentDependencies,
      config: { logger: silentLogger },
      modules: { drizzle: drizzleModule },
    })
    await drizzleAgent.initialize()
    await drizzleModule.onProvisionContext(drizzleAgent.context)

    queue = new FakeQueue()
    fixture = await seedAskarStore(askarAgent)
  }, 60_000)

  afterEach(async () => {
    await drizzleAgent.shutdown()
    await askarAgent.shutdown()
    await pool?.end()
    pool = undefined
    for (const name of databases) await onPostgres(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
    rmSync(directory, { recursive: true, force: true })
  })

  function migrator(exclusions = MigrationExclusions.none()) {
    const target = new DrizzleTarget(drizzleAgent.context)
    return new AskarToDrizzleMigrator({
      source: new AskarRecordSource(askarAgent.context),
      target,
      targetContext: drizzleAgent.context,
      ledger: new MigrationLedger(target),
      queue,
      exclusions,
      logger: silentLogger,
      concurrency: 4,
    })
  }

  const decisions = () =>
    MigrationExclusions.parse(
      `MediationRecord ${fixture.orphanMediationId}\nConnectionRecord ${fixture.repeatedConnectionIds[1]}\nLegacyRecord *`
    )

  it('lists every record it cannot carry over, and starts nothing until each is decided', async () => {
    const check = await migrator().check()

    expect(check.ready).toBe(false)
    expect(check.plan.problems).toEqual(
      expect.arrayContaining([
        `MediationRecord ${fixture.orphanMediationId} points at connection ${fixture.missingConnectionId}, which is not in the Askar store`,
        expect.stringContaining("1 record(s) of type 'LegacyRecord' have no place in the target"),
        expect.stringMatching(/^ConnectionRecord .* have the same threadId, which the target allows only once/),
      ])
    )
    const repeated = check.plan.problems.find((problem) => problem.includes('have the same threadId'))
    for (const id of fixture.repeatedConnectionIds) expect(repeated).toContain(id)
    await expect(migrator().migrate()).rejects.toThrow(MigrationFailedError)
    expect(queue.added).toEqual([])
  })

  it('migrates every record and queued message, keeping foreign keys, and verifies the result', async () => {
    const verification = await migrator(decisions()).migrate()

    expect(verification.failures).toEqual([])
    expect(verification.warnings).toEqual([])
    expect(verification.keysRouted).toBe(3)
    expect(verification.messagesQueued).toBe(3)

    // A forward to each key finds its mediation, as on the old mediator.
    const target = new DrizzleTarget(drizzleAgent.context)
    const mediationAdapter = target.adapterFor('MediationRecord')
    const found = await mediationAdapter?.query(drizzleAgent.context, { recipientKeys: [fixture.keys.second] })
    expect(found?.map((record: BaseRecord) => record.id)).toEqual([fixture.mediationId])
    const pushAdapter = target.adapterFor('PushNotificationsFcmRecord')
    if (!pushAdapter) throw new Error('no push adapter')
    const push = (await pushAdapter.getById(drizzleAgent.context, fixture.pushId)) as BaseRecord
    expect(push.createdAt.getTime()).toBeGreaterThan(fixture.seededAt.getTime() - 1)

    // Each connection's queued messages arrive oldest first, routed to the phone's current key.
    const firstConnection = queue.added.filter(({ message }) => message.connectionId === fixture.connectionId)
    expect(firstConnection.map(({ message }) => message.id)).toEqual(fixture.firstConnectionMessageIds)
    expect(queue.added.map(({ message }) => message.id).sort()).toEqual([...fixture.messageIds].sort())
    expect(firstConnection[0].message.recipientDids).toEqual([verkeyToDidKey(fixture.keys.first)])
    expect(firstConnection[0].payload).toEqual(fixture.firstPayload)
    expect(firstConnection[0].message.receivedAt.toISOString()).toBe(fixture.firstCreatedAt.toISOString())
  })

  it('refuses a second run against the same target', async () => {
    await migrator(decisions()).migrate()
    await expect(migrator(decisions()).migrate()).rejects.toThrow(/already ran against this target/)
  })

  it('lets only one of two runs started together claim the target', async () => {
    const target = new DrizzleTarget(drizzleAgent.context)
    await new MigrationLedger(target).claim()
    await expect(new MigrationLedger(target).claim()).rejects.toThrow(/already claimed/)
  })

  it('resumes an interrupted message step without queueing any message twice', async () => {
    queue.failOnCall = 2
    await expect(migrator(decisions()).migrate()).rejects.toThrow(/queue down/)
    expect(queue.added).toHaveLength(1)

    queue.failOnCall = undefined
    await expect(migrator(decisions()).migrate()).rejects.toThrow(/MIGRATION__RESUME_MESSAGES/)

    const verification = await migrator(decisions()).migrate({ resumeMessages: true })
    expect(verification.failures).toEqual([])
    expect(queue.added.map(({ message }) => message.id).sort()).toEqual([...fixture.messageIds].sort())
  })

  it('notices a record that went missing from the target after the migration', async () => {
    await migrator(decisions()).migrate()
    const target = new DrizzleTarget(drizzleAgent.context)
    await target.adapterFor('MediationRecord')?.delete(drizzleAgent.context, fixture.mediationId)

    const verification = await migrator(decisions()).verify()
    expect(verification.failures).toEqual(
      expect.arrayContaining([
        `MediationRecord ${fixture.mediationId} is missing from the target`,
        `Recipient key ${fixture.keys.first} leads to mediation(s) [] instead of [${fixture.mediationId}]`,
      ])
    )
  })
})

async function seedAskarStore(agent: Agent) {
  const seededAt = new Date()
  const storage = agent.context.resolve<StorageService<any>>(InjectionSymbols.StorageService)
  const save = (record: BaseRecord<any, any, any>) => storage.save(agent.context, record)
  const keys = { first: randomVerkey(), second: randomVerkey(), other: randomVerkey(), removed: randomVerkey() }

  const connectionId = utils.uuid()
  const otherConnectionId = utils.uuid()
  const mediationId = utils.uuid()
  const missingConnectionId = utils.uuid()
  const orphanMediationId = utils.uuid()
  const pushId = utils.uuid()

  // The mediation is stored before its connection: the store order that made the old tool drop foreign keys.
  await save(
    new DidCommMediationRecord({
      id: mediationId,
      connectionId,
      threadId: utils.uuid(),
      role: DidCommMediationRole.Mediator,
      state: DidCommMediationState.Granted,
      // Real stores have mediations that list a key twice.
      recipientKeys: [keys.first, keys.second, keys.first],
    })
  )
  await save(
    new DidCommConnectionRecord({
      id: connectionId,
      role: DidCommDidExchangeRole.Responder,
      state: DidCommDidExchangeState.Completed,
      did: 'did:peer:1zQmMediatorSide',
      theirDid: 'did:peer:1zQmPhoneSide',
    })
  )
  await save(
    new DidRecord({
      did: 'did:peer:1zQmMediatorSide',
      role: DidDocumentRole.Created,
      tags: { recipientKeyFingerprints: [verkeyToDidKey(keys.first).replace('did:key:', '')] },
    })
  )
  const push = new DidCommPushNotificationsFcmRecord({
    id: pushId,
    connectionId,
    deviceToken: 'token',
    devicePlatform: 'ios',
  })
  // Mediator A stored its push records without a creation time.
  push.createdAt = undefined as unknown as Date
  await save(push)
  await save(
    new DidCommConnectionRecord({
      id: otherConnectionId,
      role: DidCommDidExchangeRole.Responder,
      state: DidCommDidExchangeState.Completed,
    })
  )
  await save(
    new DidCommMediationRecord({
      connectionId: otherConnectionId,
      threadId: utils.uuid(),
      role: DidCommMediationRole.Mediator,
      state: DidCommMediationState.Granted,
      recipientKeys: [keys.other],
    })
  )
  await save(
    new DidCommMediationRecord({
      id: orphanMediationId,
      connectionId: missingConnectionId,
      threadId: utils.uuid(),
      role: DidCommMediationRole.Mediator,
      state: DidCommMediationState.Granted,
      recipientKeys: [randomVerkey()],
    })
  )
  // A phone that sent its connection request twice left two connections with one thread id.
  const repeatedConnectionIds = [utils.uuid(), utils.uuid()]
  const repeatedThreadId = utils.uuid()
  for (const id of repeatedConnectionIds) {
    await save(
      new DidCommConnectionRecord({
        id,
        threadId: repeatedThreadId,
        role: DidCommDidExchangeRole.Responder,
        state: DidCommDidExchangeState.ResponseSent,
      })
    )
  }
  await save(new LegacyRecord())

  const firstCreatedAt = new Date('2026-07-01T08:00:00.000Z')
  const firstPayload = packedMessageFor([keys.first, keys.removed])
  const messages = [
    { connectionId, createdAt: new Date('2026-07-01T09:00:00.000Z'), message: packedMessageFor([keys.second]) },
    { connectionId, createdAt: firstCreatedAt, message: firstPayload },
    {
      connectionId: otherConnectionId,
      createdAt: new Date('2026-07-01T10:00:00.000Z'),
      message: packedMessageFor([keys.removed]),
    },
  ].map((props) => new MessageRecord(props as never))
  for (const message of messages) await save(message)

  return {
    seededAt,
    keys,
    mediationId,
    missingConnectionId,
    orphanMediationId,
    repeatedConnectionIds,
    pushId,
    firstCreatedAt,
    firstPayload,
    connectionId,
    messageIds: messages.map((message) => message.id),
    // Stored newest first; the queue must get them oldest first.
    firstConnectionMessageIds: [messages[1].id, messages[0].id],
  }
}
