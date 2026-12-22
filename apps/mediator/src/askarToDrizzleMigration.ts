import { Agent } from '@credo-ts/core'
import { agentDependencies } from '@credo-ts/node'
import { loadAskar } from './config/askarLoader.js'
import { type ExtendedQueueTransportRepository, loadMessagePickupStorage } from './config/messagePickupLoader.js'
import { loadStorage } from './config/storageLoader.js'
import { config, logger } from './config.js'
import { AskarToDrizzleMigrator, MigrationFailedError } from './migration/AskarToDrizzleMigrator.js'
import { AskarRecordSource } from './migration/askarSource.js'
import { parseConcurrency } from './migration/concurrency.js'
import { DrizzleTarget } from './migration/drizzleTarget.js'
import { MigrationExclusions } from './migration/exclusions.js'
import { QueueTransportMessageQueue } from './migration/messageQueue.js'
import { MigrationLedger } from './migration/migrationLedger.js'

type Mode = 'check' | 'migrate' | 'verify'

/**
 * Askar to Drizzle migration of the mediator's storage. See MIGRATION_GUIDE.md.
 *
 *   check    reads the Askar store and the target, writes nothing, and lists anything that would stop a migration
 *   migrate  checks, migrates records and queued messages, then verifies; stops at the first failure
 *   verify   compares the target with the Askar store, reads only
 *
 * Environment, besides the mediator's own storage, KMS and message pickup settings:
 *   MIGRATION__EXCLUSIONS          records decided, by name, to be left out (see migration/exclusions.ts)
 *   MIGRATION__EXCLUSIONS_FILE     the same decisions, read from a file
 *   MIGRATION__RESUME_MESSAGES     'true' to finish a run that stopped while queueing messages
 *   MIGRATION__CONCURRENCY         writes and lookups in flight at once (default 8)
 */
export async function runAskarToDrizzleMigration(mode: Mode) {
  const concurrency = parseConcurrency(process.env.MIGRATION__CONCURRENCY)

  const { askar: askarModule } = await loadAskar({ enableStorage: true })
  if (!askarModule) throw new Error('Askar must be configured (ASKAR__*) to read the old store')

  const { drizzle: drizzleModule } = loadStorage()
  if (!drizzleModule) throw new Error('Drizzle storage must be configured (STORAGE__TYPE=drizzle) as the target')

  const exclusionsFile = process.env.MIGRATION__EXCLUSIONS_FILE
  const inlineExclusions = process.env.MIGRATION__EXCLUSIONS
  if (exclusionsFile && inlineExclusions) {
    throw new Error('Set MIGRATION__EXCLUSIONS or MIGRATION__EXCLUSIONS_FILE, not both')
  }
  const exclusions = exclusionsFile
    ? MigrationExclusions.fromFile(exclusionsFile)
    : inlineExclusions
      ? MigrationExclusions.parse(inlineExclusions)
      : MigrationExclusions.none()

  const drizzleAgent = new Agent({
    dependencies: agentDependencies,
    config: { logger },
    modules: { drizzle: drizzleModule },
  })
  const askarAgent = new Agent({
    dependencies: agentDependencies,
    config: { logger },
    modules: { askar: askarModule },
  })

  let queueRepository: ExtendedQueueTransportRepository | undefined
  try {
    await drizzleAgent.initialize()
    await askarAgent.initialize()
    await drizzleModule.onProvisionContext(drizzleAgent.context)

    // The credo queue keeps messages in the agent's own storage, which has no table for them under Drizzle.
    const queueType = config.messagePickup.storage.type
    if (queueType === 'dynamodb' || queueType === 'postgres') {
      queueRepository = await loadMessagePickupStorage()
      await queueRepository.initialize?.(drizzleAgent)
    }

    const target = new DrizzleTarget(drizzleAgent.context)
    const migrator = new AskarToDrizzleMigrator({
      source: new AskarRecordSource(askarAgent.context),
      target,
      targetContext: drizzleAgent.context,
      ledger: new MigrationLedger(target),
      queue: queueRepository ? new QueueTransportMessageQueue(queueRepository, drizzleAgent.context) : undefined,
      exclusions,
      logger,
      concurrency,
    })

    if (mode === 'check') {
      const check = await migrator.check()
      migrator.reportCheck(check)
      return check.ready
    }
    if (mode === 'verify') {
      const verification = await migrator.verify({ checkQueue: false })
      return verification.failures.length === 0
    }

    await migrator.migrate({ resumeMessages: process.env.MIGRATION__RESUME_MESSAGES === 'true' })
    logger.info('Migration complete and verified')
    return true
  } finally {
    await queueRepository?.shutdown?.(drizzleAgent.context)
    if (drizzleAgent.isInitialized) await drizzleAgent.shutdown()
    if (askarAgent.isInitialized) await askarAgent.shutdown()
  }
}

const mode = (process.argv[2] ?? 'check') as Mode
if (!['check', 'migrate', 'verify'].includes(mode)) {
  logger.error(`Unknown mode '${mode}'. Use check, migrate or verify.`)
  process.exit(2)
}

runAskarToDrizzleMigration(mode).then(
  (passed) => process.exit(passed ? 0 : 1),
  (error) => {
    logger.error(error instanceof MigrationFailedError ? error.message : 'Migration stopped by an error', {
      error,
    })
    process.exit(1)
  }
)
