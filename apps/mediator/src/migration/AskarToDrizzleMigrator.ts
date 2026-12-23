import { recordToInstance } from '@credo-ts/askar'
import { type AgentContext, type BaseRecord, type Logger, StorageVersionRecord } from '@credo-ts/core'
import type { DidCommEncryptedMessage } from '@credo-ts/didcomm'
import type { AnyDrizzleAdapter } from '@credo-ts/drizzle-storage'
import type { EntryObject } from '@openwallet-foundation/askar-nodejs'
import { type AskarRecordSource, entryValue } from './askarSource.js'
import { forEachWithConcurrency } from './concurrency.js'
import type { DrizzleTarget } from './drizzleTarget.js'
import type { MigrationExclusions } from './exclusions.js'
import { recipientKeysOfPackedMessage } from './jwe.js'
import type { MigrationMessageQueue } from './messageQueue.js'
import type { MigrationLedger } from './migrationLedger.js'
import { type AskarInventory, type MigrationPlan, planMigration, type StorageLayout } from './plan.js'
import { differingTags } from './tags.js'

/** The record type mediator A used for its queued messages (its storage message queue). */
export const QUEUED_MESSAGE_CATEGORY = 'MessageRecord'

const BATCH_SIZE = 500

export interface AskarToDrizzleMigratorOptions {
  source: AskarRecordSource
  target: DrizzleTarget
  targetContext: AgentContext
  ledger: MigrationLedger
  /** Needed only when the Askar store holds queued messages. */
  queue?: MigrationMessageQueue
  exclusions: MigrationExclusions
  logger: Logger
  /** Writes and lookups in flight at once. */
  concurrency?: number
}

export interface MigrationCheck {
  plan: MigrationPlan
  /** Record types the target already holds rows for. A fresh migration needs an empty target. */
  nonEmptyTables: Array<{ category: string; rows: number }>
  /** Connections that already have messages waiting in the target queue. */
  connectionsWithQueuedMessages: string[]
  ready: boolean
}

export interface VerificationResult {
  failures: string[]
  warnings: string[]
  recordsCompared: number
  keysRouted: number
  messagesQueued: number
}

export class MigrationFailedError extends Error {
  public constructor(
    message: string,
    public readonly reason?: unknown
  ) {
    super(message)
    this.name = 'MigrationFailedError'
  }
}

/**
 * Moves a mediator's records from its Askar store to Drizzle, and its queued messages to the message queue, with
 * nothing dropped silently:
 * - it starts only into an empty target that no other run has claimed, and only when every record either has a
 *   place in the target or is left out by name in the exclusions file;
 * - it writes connections before the records that reference them, so the target's foreign keys stay in place;
 * - it stops at the first write that fails, and afterwards compares every record, every routing key and every
 *   queued message with the Askar store.
 * The Askar store is only read.
 */
export class AskarToDrizzleMigrator {
  private readonly concurrency: number
  /** Creation time given to a record the Askar store kept without one (mediator A's push records). */
  private readonly runStartedAt = new Date()
  private layout?: StorageLayout
  private inventory?: AskarInventory

  public constructor(private readonly options: AskarToDrizzleMigratorOptions) {
    this.concurrency = options.concurrency ?? 8
  }

  private get logger() {
    return this.options.logger
  }

  /** Reads the Askar store and the target, writes nothing, and reports whether a fresh migration can start. */
  public async check(): Promise<MigrationCheck> {
    const plan = await this.plan()
    const nonEmptyTables = await this.options.target.nonEmptyTables()

    const connectionsWithQueuedMessages: string[] = []
    if (plan.messages.length > 0) {
      if (!this.options.queue) {
        plan.problems.push(
          `The Askar store holds ${plan.messages.length} queued message(s), but no message queue is configured to move them to: set MESSAGE_PICKUP__STORAGE__TYPE to the queue the new mediator uses`
        )
      } else {
        await forEachWithConcurrency(
          new Set(plan.messages.map((message) => message.connectionId)),
          this.concurrency,
          async (connectionId) => {
            if ((await this.options.queue?.availableCount(connectionId)) ?? 0) {
              connectionsWithQueuedMessages.push(connectionId)
            }
          }
        )
      }
    }

    return {
      plan,
      nonEmptyTables,
      connectionsWithQueuedMessages,
      ready: plan.problems.length === 0 && nonEmptyTables.length === 0 && connectionsWithQueuedMessages.length === 0,
    }
  }

  /**
   * Runs the whole migration, then the verification. With `resumeMessages`, continues a run whose records were
   * migrated but whose message step stopped, queueing only the messages that are not queued yet.
   */
  public async migrate({ resumeMessages = false }: { resumeMessages?: boolean } = {}): Promise<VerificationResult> {
    const { ledger } = this.options
    const run = await ledger.read()
    let plan: MigrationPlan

    if (!run) {
      // Claim first: a second run started at the same time fails here, before either run checks or writes.
      await ledger.claim()
      const check = await this.check()
      this.reportCheck(check)
      if (!check.ready) {
        throw new MigrationFailedError(
          'The migration did not start: resolve every problem listed above. Nothing was written apart from the run claim, so reset the target schema before the next run.'
        )
      }
      plan = check.plan
      await this.migrateRecords(plan)
      await ledger.complete('records_completed_at')
    } else if (resumeMessages && run.recordsCompletedAt && !run.messagesCompletedAt) {
      this.logger.info(`Resuming the message step of the migration that started at ${run.startedAt}`)
      plan = await this.plan()
      if (plan.problems.length > 0) {
        this.reportProblems(plan.problems)
        throw new MigrationFailedError('The Askar store no longer matches the run being resumed')
      }
    } else {
      throw new MigrationFailedError(
        run.recordsCompletedAt && !run.messagesCompletedAt
          ? `A migration that started at ${run.startedAt} stopped during the message step. Run again with MIGRATION__RESUME_MESSAGES=true to finish it, or reset the target schema and start over.`
          : `A migration that started at ${run.startedAt} already ran against this target. Reset the target schema before migrating again, or run the verification on its own.`
      )
    }

    await this.migrateMessages(plan)
    await ledger.complete('messages_completed_at')

    const verification = await this.verify({ checkQueue: true })
    if (verification.failures.length > 0) {
      throw new MigrationFailedError(
        `The verification found ${verification.failures.length} difference(s) between the Askar store and the target`
      )
    }
    await ledger.complete('verified_at')
    return verification
  }

  /** Compares the target with the Askar store, record by record. Reads only. */
  public async verify({ checkQueue = false }: { checkQueue?: boolean } = {}): Promise<VerificationResult> {
    const plan = await this.plan()
    const layout = await this.storageLayout()
    const { target, targetContext, exclusions } = this.options
    const failures: string[] = [...plan.problems.map((problem) => `Unresolved: ${problem}`)]
    const warnings: string[] = [...plan.warnings]
    let recordsCompared = 0

    for (const category of plan.recordCategories) {
      const adapter = this.adapter(category)
      const expected = new Set(
        (this.inventory?.idsByCategory.get(category) ?? []).filter((id) => !exclusions.excludes(category, id))
      )
      const actual = new Set(await target.ids(adapter))

      for (const id of expected) if (!actual.has(id)) failures.push(`${category} ${id} is missing from the target`)
      for (const id of actual) {
        if (!expected.has(id) && !isOwnStorageVersion(category, id)) {
          failures.push(`${category} ${id} is in the target but not in the Askar store`)
        }
      }

      await this.forEachEntry(category, async (entry) => {
        if (exclusions.excludes(category, entry.name) || !actual.has(entry.name)) return
        const before = recordToInstance(entry, adapter.recordClass) as BaseRecord
        const after = (await adapter.getById(targetContext, entry.name)) as BaseRecord
        recordsCompared++

        const tags = differingTags(before, after)
        if (tags.length > 0) failures.push(`${category} ${entry.name} differs in: ${tags.join(', ')}`)
        if (hasCreationTime(before) && before.createdAt.getTime() !== after.createdAt.getTime()) {
          failures.push(`${category} ${entry.name} has a different creation time`)
        }
      })
    }

    // Every key a forward can be addressed to must lead to the same mediation as before.
    const mediationsByKey = new Map<string, string[]>()
    for (const mediation of this.inventory?.mediations ?? []) {
      if (exclusions.excludes(layout.mediationCategory, mediation.id)) continue
      for (const key of mediation.recipientKeys) pushTo(mediationsByKey, key, mediation.id)
    }
    const mediationAdapter = this.adapter(layout.mediationCategory)
    await forEachWithConcurrency(mediationsByKey, this.concurrency, async ([key, expectedIds]) => {
      const found = await mediationAdapter.query(targetContext, { recipientKeys: [key] })
      const foundIds = found.map((record: BaseRecord) => record.id).sort()
      if (JSON.stringify(foundIds) !== JSON.stringify([...expectedIds].sort())) {
        failures.push(
          `Recipient key ${key} leads to mediation(s) [${foundIds.join(', ')}] instead of [${expectedIds.join(', ')}]`
        )
      }
    })

    const queued = await this.options.ledger.queuedMessages()
    const planned = new Map(plan.messages.map((message) => [message.id, message.connectionId]))
    for (const [id] of planned) if (!queued.has(id)) failures.push(`${QUEUED_MESSAGE_CATEGORY} ${id} was not queued`)
    for (const [id] of queued) {
      if (!planned.has(id)) failures.push(`${QUEUED_MESSAGE_CATEGORY} ${id} was queued but is not in the Askar store`)
    }

    if (checkQueue && this.options.queue && queued.size > 0) {
      // The queue backends cap or filter their counts, so this checks that every connection's messages are
      // visible to pickup, not the exact number.
      const connections = new Set(queued.values())
      await forEachWithConcurrency(connections, this.concurrency, async (connectionId) => {
        if (((await this.options.queue?.availableCount(connectionId)) ?? 0) === 0) {
          failures.push(`Connection ${connectionId} has no messages available in the queue after the migration`)
        }
      })
    }

    const result = {
      failures,
      warnings,
      recordsCompared,
      keysRouted: mediationsByKey.size,
      messagesQueued: queued.size,
    }
    this.reportVerification(result)
    return result
  }

  private async plan(): Promise<MigrationPlan> {
    const layout = await this.storageLayout()
    this.inventory = await this.readInventory(layout)
    return planMigration(this.inventory, layout, this.options.exclusions)
  }

  private async storageLayout(): Promise<StorageLayout> {
    if (this.layout) return this.layout
    const { target } = this.options
    this.layout = {
      adapterCategories: new Set(target.adapters.map((adapter) => adapter.recordClass.type)),
      connectionCategory: target.connectionCategory,
      mediationCategory: target.mediationCategory,
      connectionChildCategories: target.connectionChildCategories(),
      uniqueRules: target.uniqueRules(),
      messageCategory: QUEUED_MESSAGE_CATEGORY,
    }
    return this.layout
  }

  private async readInventory(layout: StorageLayout): Promise<AskarInventory> {
    const inventory: AskarInventory = {
      idsByCategory: new Map(),
      connectionLinks: new Map(),
      mediations: [],
      messages: [],
      uniqueValues: layout.uniqueRules.map((rule) => ({ ...rule, idsByValue: new Map() })),
    }

    for await (const entry of this.options.source.entries()) {
      const { category, name: id } = entry
      pushTo(inventory.idsByCategory, category, id)

      const isChild = layout.connectionChildCategories.has(category)
      const isMediation = category === layout.mediationCategory
      const isMessage = category === layout.messageCategory
      const uniqueValues = inventory.uniqueValues.filter((rule) => rule.category === category)
      if (!isChild && !isMediation && !isMessage && uniqueValues.length === 0) continue

      let value: Record<string, unknown>
      try {
        value = entryValue(entry)
      } catch {
        if (isMessage) inventory.messages.push({ id, error: 'value is not JSON' })
        else if (isChild) pushTo(inventory.connectionLinks, category, { id })
        continue
      }
      for (const { fields, idsByValue } of uniqueValues) {
        const values = fields.map((field) => value[field])
        // As in the database, a record without a value never clashes.
        if (values.every((fieldValue) => fieldValue !== undefined && fieldValue !== null)) {
          pushTo(idsByValue, JSON.stringify(values), id)
        }
      }
      const connectionId = typeof value.connectionId === 'string' ? value.connectionId : undefined

      if (isChild) pushTo(inventory.connectionLinks, category, { id, connectionId })
      if (isMediation) {
        // Some mediations list a key twice. It still leads to one mediation, so count it once.
        const keys = Array.isArray(value.recipientKeys) ? [...new Set(value.recipientKeys.map(String))] : []
        inventory.mediations.push({ id, connectionId, recipientKeys: keys })
      }
      if (isMessage) {
        try {
          inventory.messages.push({
            id,
            connectionId,
            createdAt: typeof value.createdAt === 'string' ? value.createdAt : undefined,
            recipientKeys: recipientKeysOfPackedMessage(value.message),
          })
        } catch (error) {
          inventory.messages.push({ id, connectionId, error: (error as Error).message })
        }
      }
    }

    return inventory
  }

  private async migrateRecords(plan: MigrationPlan) {
    const { targetContext, exclusions } = this.options

    for (const category of plan.recordCategories) {
      const adapter = this.adapter(category)
      const expected = plan.counts.find((count) => count.category === category)?.toMigrate ?? 0
      let written = 0
      let undated = 0

      await this.forEachEntry(category, async (entry) => {
        if (exclusions.excludes(category, entry.name)) return
        const record = recordToInstance(entry, adapter.recordClass) as BaseRecord
        if (!hasCreationTime(record)) {
          // The target requires a creation time. Record types that never set one get the start of this run,
          // which is what the column default in the old runbook gave them; it is reported, not hidden.
          record.createdAt = this.runStartedAt
          undated++
        }
        try {
          if (record instanceof StorageVersionRecord && record.id === StorageVersionRecord.storageVersionRecordId) {
            await adapter.update(targetContext, record)
          } else {
            await adapter.insert(targetContext, record)
          }
        } catch (error) {
          throw new MigrationFailedError(`Writing ${category} ${entry.name} failed: ${(error as Error).message}`, error)
        }
        written++
      })

      if (written !== expected) {
        throw new MigrationFailedError(
          `Wrote ${written} ${category} record(s) but the check counted ${expected}: the Askar store changed during the migration. Stop every mediator using it, reset the target schema and start over.`
        )
      }
      this.logger.info(`Migrated ${written} ${category} record(s)`)
      if (undated > 0) {
        this.logger.warn(
          `${undated} ${category} record(s) had no creation time in the Askar store; they were given ${this.runStartedAt.toISOString()}`
        )
      }
    }
  }

  private async migrateMessages(plan: MigrationPlan) {
    if (plan.messages.length === 0) return
    const { queue, ledger, source } = this.options
    if (!queue) throw new MigrationFailedError('No message queue is configured for the queued messages')

    const alreadyQueued = await ledger.queuedMessages()
    const pending = plan.messages.filter((message) => !alreadyQueued.has(message.id))
    this.logger.info(`Queueing ${pending.length} message(s) (${alreadyQueued.size} already queued by this run)`)

    // Messages of one connection go in order; connections go in parallel.
    const byConnection = new Map<string, typeof pending>()
    for (const message of pending) pushTo(byConnection, message.connectionId, message)

    let queuedCount = 0
    await forEachWithConcurrency(byConnection.values(), this.concurrency, async (messages) => {
      for (const message of messages) {
        const entry = await source.fetch(QUEUED_MESSAGE_CATEGORY, message.id)
        if (!entry) {
          throw new MigrationFailedError(
            `${QUEUED_MESSAGE_CATEGORY} ${message.id} disappeared from the Askar store during the migration`
          )
        }
        try {
          await queue.add(message, entryValue(entry).message as DidCommEncryptedMessage)
        } catch (error) {
          throw new MigrationFailedError(
            `Queueing ${QUEUED_MESSAGE_CATEGORY} ${message.id} failed: ${(error as Error).message}`,
            error
          )
        }
        // A stop between these two lines queues this one message again on resume; nothing else is repeated.
        await ledger.recordQueued(message.id, message.connectionId)
        queuedCount++
      }
    })
    this.logger.info(`Queued ${queuedCount} message(s)`)
  }

  private adapter(category: string): AnyDrizzleAdapter {
    const adapter = this.options.target.adapterFor(category)
    if (!adapter) throw new MigrationFailedError(`The target has no table for ${category}`)
    return adapter
  }

  private async forEachEntry(category: string, handle: (entry: EntryObject) => Promise<void>) {
    let batch: EntryObject[] = []
    for await (const entry of this.options.source.entries(category)) {
      batch.push(entry)
      if (batch.length >= BATCH_SIZE) {
        await forEachWithConcurrency(batch, this.concurrency, handle)
        batch = []
      }
    }
    await forEachWithConcurrency(batch, this.concurrency, handle)
  }

  public reportCheck(check: MigrationCheck) {
    for (const count of check.plan.counts) {
      this.logger.info(
        `${count.category}: ${count.found} found, ${count.excluded} left out, ${count.toMigrate} to ${count.destination === 'none' ? 'nowhere' : count.destination}`
      )
    }
    this.logger.info(`${check.plan.messages.length} queued message(s) to move to the message queue`)
    for (const warning of check.plan.warnings) this.logger.warn(warning)
    for (const table of check.nonEmptyTables) {
      this.logger.error(`The target already holds ${table.rows} ${table.category} record(s); it must be empty`)
    }
    for (const connectionId of check.connectionsWithQueuedMessages) {
      this.logger.error(`The message queue already holds messages for connection ${connectionId}`)
    }
    this.reportProblems(check.plan.problems)
    this.logger.info(check.ready ? 'Check passed: the migration can start' : 'Check failed: the migration cannot start')
  }

  private reportProblems(problems: string[]) {
    for (const problem of problems) this.logger.error(problem)
  }

  private reportVerification(result: VerificationResult) {
    for (const warning of result.warnings) this.logger.warn(warning)
    for (const failure of result.failures) this.logger.error(failure)
    this.logger.info(
      `Verification: ${result.recordsCompared} record(s) compared, ${result.keysRouted} routing key(s) checked, ${result.messagesQueued} message(s) queued, ${result.failures.length} difference(s)`
    )
  }
}

function pushTo<K, V>(map: Map<K, V[]>, key: K, value: V) {
  const list = map.get(key)
  if (list) list.push(value)
  else map.set(key, [value])
}

function hasCreationTime(record: BaseRecord) {
  return record.createdAt instanceof Date && !Number.isNaN(record.createdAt.getTime())
}

function isOwnStorageVersion(category: string, id: string) {
  return category === StorageVersionRecord.type && id === StorageVersionRecord.storageVersionRecordId
}
