import { randomUUID } from 'node:crypto'
import path from 'node:path'
import { Agent, DidRepository, Kms, TypedArrayEncoder } from '@credo-ts/core'
import { DidCommConnectionRepository, DidCommMediationRepository } from '@credo-ts/didcomm'
import { DidCommPushNotificationsFcmRepository } from '@credo-ts/didcomm-push-notifications'
import { DrizzleStorageModule } from '@credo-ts/drizzle-storage'
import { didcommBundle } from '@credo-ts/drizzle-storage/didcomm'
import { agentDependencies } from '@credo-ts/node'
import { drizzle } from 'drizzle-orm/node-postgres'
import { migrate } from 'drizzle-orm/node-postgres/migrator'
import { Client, Pool } from 'pg'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { mediatorBundle } from './bundle.js'

// Needs Postgres on localhost:5432 (user and password 'postgres'), as in docker-compose.yml and the quality workflow.
const postgres = { host: 'localhost', port: 5432, user: 'postgres', password: 'postgres' }
const databaseName = `storage_lookups_${randomUUID().replace(/-/g, '')}`

const libraryMigrations = path.join(
  path.dirname(new URL(import.meta.resolve('@credo-ts/drizzle-storage')).pathname),
  '..',
  'migrations'
)

async function onPostgres(statement: string) {
  const admin = new Client(postgres)
  await admin.connect()
  try {
    await admin.query(statement)
  } finally {
    await admin.end()
  }
}

const recipientKey = Kms.PublicJwk.fromPublicKey({
  kty: 'OKP',
  crv: 'Ed25519',
  publicKey: TypedArrayEncoder.fromHex('01'.repeat(32)),
})

describe('storage lookups on Postgres', () => {
  let agent: Agent
  let pool: Pool
  let statements: Array<{ query: string; params: unknown[] }> = []

  beforeAll(async () => {
    await onPostgres(`CREATE DATABASE ${databaseName}`)
    pool = new Pool({ ...postgres, database: databaseName })
    const database = drizzle(pool, { logger: { logQuery: (query, params) => statements.push({ query, params }) } })
    for (const [name, migrationsFolder] of [
      ['core', path.join(libraryMigrations, 'core', 'postgres')],
      ['didcomm', path.join(libraryMigrations, 'didcomm', 'postgres')],
      ['mediator', path.join(import.meta.dirname, '..', '..', 'migrations', 'postgres')],
    ]) {
      await migrate(database, { migrationsFolder, migrationsTable: `__drizzle_migrations_${name}` })
    }

    const drizzleModule = new DrizzleStorageModule({ database, bundles: [didcommBundle, mediatorBundle] })
    agent = new Agent({ dependencies: agentDependencies, modules: { drizzle: drizzleModule } })
    await agent.initialize()
    await drizzleModule.onProvisionContext(agent.context)

    // Enough wallets that Postgres picks a plan as it would in production, not a scan of a nearly empty table.
    const context = agent.context.contextCorrelationId
    await pool.query(
      `INSERT INTO "DidcommConnection" (context_correlation_id, id, created_at, updated_at, state, role, did, their_did)
       SELECT $1, 'connection-' || n, now(), now(), 'completed', 'responder', 'did:peer:ours-' || n, 'did:peer:theirs-' || n
       FROM generate_series(1, 5000) n`,
      [context]
    )
    await pool.query(
      `INSERT INTO "DidcommMediation"
         (context_correlation_id, id, created_at, updated_at, state, role, connection_id, thread_id, recipient_keys, routing_keys)
       SELECT $1, 'mediation-' || n, now(), now(), 'granted', 'MEDIATOR', 'connection-' || n, 'thread-' || n,
         ARRAY['key-' || n, 'second-key-' || n], ARRAY[]::text[]
       FROM generate_series(1, 5000) n`,
      [context]
    )
    await pool.query(
      `INSERT INTO "PushNotificationsFcm" (context_correlation_id, id, created_at, updated_at, device_token, device_platform, connection_id)
       SELECT $1, 'push-' || n, now(), now(), 'token', 'ios', 'connection-' || n FROM generate_series(1, 5000) n`,
      [context]
    )
    await pool.query(
      `INSERT INTO "Did" (context_correlation_id, id, created_at, updated_at, did, role, method, method_specific_identifier,
         recipient_key_fingerprints, alternative_dids)
       SELECT $1, 'did-' || n, now(), now(), 'did:peer:ours-' || n, 'created', 'peer', 'ours-' || n,
         jsonb_build_array(CASE WHEN n = 42 THEN $2 ELSE 'fingerprint-' || n END), ARRAY['did:peer:other-' || n]
       FROM generate_series(1, 5000) n`,
      [context, recipientKey.fingerprint]
    )
    await pool.query('ANALYZE')
  }, 60_000)

  afterAll(async () => {
    await agent?.shutdown()
    await pool?.end()
    await onPostgres(`DROP DATABASE IF EXISTS ${databaseName} WITH (FORCE)`)
  })

  const lookups: Array<[string, () => Promise<{ id: string } | null>, string, string[]]> = [
    [
      'a mediation by routing key (every forward)',
      () => agent.context.resolve(DidCommMediationRepository).getSingleByRecipientKey(agent.context, 'second-key-42'),
      'mediation-42',
      ['mediator_mediation_recipient_keys_idx'],
    ],
    [
      'a mediation by connection',
      () => agent.context.resolve(DidCommMediationRepository).getByConnectionId(agent.context, 'connection-42'),
      'mediation-42',
      ['mediator_mediation_connection_id_idx'],
    ],
    [
      'a connection by its two DIDs (every message from a wallet)',
      () =>
        agent.context
          .resolve(DidCommConnectionRepository)
          .findByDids(agent.context, { ourDid: 'did:peer:ours-42', theirDid: 'did:peer:theirs-42' }),
      'connection-42',
      ['mediator_connection_'],
    ],
    [
      'a DID by the key a message was encrypted to',
      () => agent.context.resolve(DidRepository).findCreatedDidByRecipientKey(agent.context, recipientKey),
      'did-42',
      ['mediator_did_recipient_key_fingerprints_idx'],
    ],
    [
      'a DID by its value',
      () => agent.context.resolve(DidRepository).findCreatedDid(agent.context, 'did:peer:ours-42'),
      'did-42',
      ['mediator_did_did_idx', 'mediator_did_alternative_dids_idx'],
    ],
    [
      'a DID by an alternative DID',
      () => agent.context.resolve(DidRepository).findCreatedDid(agent.context, 'did:peer:other-42'),
      'did-42',
      ['mediator_did_did_idx', 'mediator_did_alternative_dids_idx'],
    ],
    [
      'a push registration by connection',
      () =>
        agent.context
          .resolve(DidCommPushNotificationsFcmRepository)
          .findSingleByQuery(agent.context, { connectionId: 'connection-42' }),
      'push-42',
      ['mediator_push_connection_id_idx'],
    ],
  ]

  it.each(lookups)('finds %s through an index', async (_name, lookup, expectedId, indexes) => {
    statements = []
    expect((await lookup())?.id).toBe(expectedId)
    expect(statements).toHaveLength(1)

    const [{ query, params }] = statements
    const { rows } = await pool.query(`EXPLAIN ${query}`, params)
    const plan = rows.map((row) => row['QUERY PLAN']).join('\n')
    for (const index of indexes) expect(plan).toContain(index)
    expect(plan).not.toContain('Seq Scan')
  })

  it('needs every key of a lookup to be in the array, not just one', async () => {
    const mediations = agent.context.resolve(DidCommMediationRepository)
    const find = (recipientKeys: string[]) => mediations.findByQuery(agent.context, { recipientKeys })

    expect(await find(['key-42', 'second-key-42'])).toHaveLength(1)
    expect(await find(['key-42', 'key-43'])).toHaveLength(0)
  })
})
