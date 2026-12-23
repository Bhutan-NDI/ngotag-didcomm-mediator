import { type AgentContext, StorageVersionRecord } from '@credo-ts/core'
import { DidCommConnectionRecord, DidCommMediationRecord } from '@credo-ts/didcomm'
import { type AnyDrizzleAdapter, DrizzleStorageModuleConfig } from '@credo-ts/drizzle-storage'
import { and, count, eq, getTableColumns, ne, type SQL } from 'drizzle-orm'
import { getTableConfig, PgDatabase } from 'drizzle-orm/pg-core'
import type { UniqueRule } from './plan.js'

/** The Drizzle database the migration writes to, seen through the record adapters the mediator registers. */
export class DrizzleTarget {
  public readonly adapters: AnyDrizzleAdapter[]
  private readonly database: AnyDrizzleAdapter['database']

  public constructor(private readonly agentContext: AgentContext) {
    const config = agentContext.resolve(DrizzleStorageModuleConfig)
    this.adapters = config.adapters
    this.database = config.database
  }

  public get isPostgres() {
    return this.database instanceof PgDatabase
  }

  public adapterFor(category: string): AnyDrizzleAdapter | undefined {
    return this.adapters.find((adapter) => adapter.recordClass.type === category)
  }

  public get connectionCategory() {
    return DidCommConnectionRecord.type
  }

  public get mediationCategory() {
    return DidCommMediationRecord.type
  }

  /** Record types whose table has a foreign key to the connection table. */
  public connectionChildCategories(): Set<string> {
    const connectionAdapter = this.adapterFor(this.connectionCategory)
    if (!connectionAdapter) throw new Error('The target has no table for connections')

    const connectionTable = connectionAdapter.table.postgres
    return new Set(
      this.adapters
        .filter((adapter) =>
          getTableConfig(adapter.table.postgres).foreignKeys.some(
            (foreignKey) => foreignKey.reference().foreignTable === connectionTable
          )
        )
        .map((adapter) => adapter.recordClass.type)
    )
  }

  /** The unique constraints of every table, as record fields. All records go to one agent context, so it is left out. */
  public uniqueRules(): UniqueRule[] {
    return this.adapters.flatMap((adapter) => {
      const table = adapter.table.postgres
      const columns = getTableColumns(table) as Record<string, { name: string }>
      const fieldByColumn = new Map(Object.entries(columns).map(([field, { name }]) => [name, field]))
      return getTableConfig(table).uniqueConstraints.map((constraint) => ({
        category: adapter.recordClass.type,
        fields: constraint.columns
          .map((column) => fieldByColumn.get(column.name) ?? column.name)
          .filter((field) => field !== 'contextCorrelationId'),
      }))
    })
  }

  private table(adapter: AnyDrizzleAdapter) {
    // Both dialects describe the same columns; the query builder needs the one matching the database.
    // biome-ignore lint/suspicious/noExplicitAny: the two table types share every column used here
    return (this.isPostgres ? adapter.table.postgres : adapter.table.sqlite) as any
  }

  private contextFilter(adapter: AnyDrizzleAdapter): SQL {
    return eq(this.table(adapter).contextCorrelationId, this.agentContext.contextCorrelationId)
  }

  /** Rows per record type that hold anything but the storage version the target creates for itself. */
  public async nonEmptyTables(): Promise<Array<{ category: string; rows: number }>> {
    const result: Array<{ category: string; rows: number }> = []
    for (const adapter of this.adapters) {
      const table = this.table(adapter)
      const filter =
        adapter.recordClass.type === StorageVersionRecord.type
          ? and(this.contextFilter(adapter), ne(table.id, StorageVersionRecord.storageVersionRecordId))
          : this.contextFilter(adapter)
      // biome-ignore lint/suspicious/noExplicitAny: select on either dialect
      const [row] = await (this.database as any).select({ rows: count() }).from(table).where(filter)
      const rows = Number(row?.rows ?? 0)
      if (rows > 0) result.push({ category: adapter.recordClass.type, rows })
    }
    return result
  }

  public async ids(adapter: AnyDrizzleAdapter): Promise<string[]> {
    const table = this.table(adapter)
    // biome-ignore lint/suspicious/noExplicitAny: select on either dialect
    const rows: Array<{ id: string }> = await (this.database as any)
      .select({ id: table.id })
      .from(table)
      .where(this.contextFilter(adapter))
    return rows.map((row) => row.id)
  }

  public async run(query: SQL): Promise<void> {
    // biome-ignore lint/suspicious/noExplicitAny: the dialects name their raw-statement call differently
    const database = this.database as any
    if (this.isPostgres) await database.execute(query)
    else await database.run(query)
  }

  public async rows<T>(query: SQL): Promise<T[]> {
    // biome-ignore lint/suspicious/noExplicitAny: the dialects name their raw-query call differently
    const database = this.database as any
    if (this.isPostgres) return (await database.execute(query)).rows as T[]
    return (await database.all(query)) as T[]
  }
}
