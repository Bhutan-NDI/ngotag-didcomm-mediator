import { sql } from 'drizzle-orm'
import type { DrizzleTarget } from './drizzleTarget.js'

export interface MigrationRun {
  startedAt: string
  recordsCompletedAt?: string
  messagesCompletedAt?: string
  verifiedAt?: string
}

type RunStep = 'records_completed_at' | 'messages_completed_at' | 'verified_at'

/**
 * Bookkeeping the migration keeps in the target database, next to the data it writes:
 * - one run row, claimed before anything is written, so a second run started against the same target stops
 *   instead of writing into it;
 * - one row per queued message, so an interrupted message step can resume without queueing a message twice.
 *
 * The mediator itself never reads these tables. Resetting the target schema removes them with everything else.
 */
export class MigrationLedger {
  public constructor(private readonly target: DrizzleTarget) {}

  public async ensureTables() {
    await this.target.run(sql`
      CREATE TABLE IF NOT EXISTS "MediatorMigrationRun" (
        "id" integer PRIMARY KEY,
        "started_at" text NOT NULL,
        "records_completed_at" text,
        "messages_completed_at" text,
        "verified_at" text
      )`)
    await this.target.run(sql`
      CREATE TABLE IF NOT EXISTS "MediatorMigrationQueuedMessage" (
        "askar_id" text PRIMARY KEY,
        "connection_id" text NOT NULL,
        "queued_at" text NOT NULL
      )`)
  }

  /** The run recorded in the target, or undefined when no migration has started against it. */
  public async read(): Promise<MigrationRun | undefined> {
    const exists = await this.tableExists('MediatorMigrationRun')
    if (!exists) return undefined

    const [row] = await this.target.rows<Record<string, string | null>>(
      sql`SELECT "started_at", "records_completed_at", "messages_completed_at", "verified_at" FROM "MediatorMigrationRun" WHERE "id" = 1`
    )
    if (!row) return undefined
    return {
      startedAt: row.started_at as string,
      recordsCompletedAt: row.records_completed_at ?? undefined,
      messagesCompletedAt: row.messages_completed_at ?? undefined,
      verifiedAt: row.verified_at ?? undefined,
    }
  }

  /** Claims the target for this run. Fails when another run has claimed it, even one still in progress. */
  public async claim() {
    await this.ensureTables()
    try {
      await this.target.run(
        sql`INSERT INTO "MediatorMigrationRun" ("id", "started_at") VALUES (1, ${new Date().toISOString()})`
      )
    } catch (error) {
      throw new Error(
        `Another migration run has already claimed this target database. Reset the target schema before starting again. (${(error as Error).message})`
      )
    }
  }

  public async complete(step: RunStep) {
    const now = new Date().toISOString()
    if (step === 'records_completed_at') {
      await this.target.run(sql`UPDATE "MediatorMigrationRun" SET "records_completed_at" = ${now} WHERE "id" = 1`)
    } else if (step === 'messages_completed_at') {
      await this.target.run(sql`UPDATE "MediatorMigrationRun" SET "messages_completed_at" = ${now} WHERE "id" = 1`)
    } else {
      await this.target.run(sql`UPDATE "MediatorMigrationRun" SET "verified_at" = ${now} WHERE "id" = 1`)
    }
  }

  public async queuedMessages(): Promise<Map<string, string>> {
    if (!(await this.tableExists('MediatorMigrationQueuedMessage'))) return new Map()
    const rows = await this.target.rows<{ askar_id: string; connection_id: string }>(
      sql`SELECT "askar_id", "connection_id" FROM "MediatorMigrationQueuedMessage"`
    )
    return new Map(rows.map((row) => [row.askar_id, row.connection_id]))
  }

  public async recordQueued(askarId: string, connectionId: string) {
    await this.target.run(
      sql`INSERT INTO "MediatorMigrationQueuedMessage" ("askar_id", "connection_id", "queued_at") VALUES (${askarId}, ${connectionId}, ${new Date().toISOString()})`
    )
  }

  private async tableExists(name: string) {
    const rows = this.target.isPostgres
      ? await this.target.rows(sql`SELECT 1 FROM information_schema.tables WHERE table_name = ${name}`)
      : await this.target.rows(sql`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ${name}`)
    return rows.length > 0
  }
}
