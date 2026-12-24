import type { MigrationExclusions } from './exclusions.js'
import { recipientDidsForQueuedMessage } from './jwe.js'

/** What the read-only pass over the Askar store found. Holds ids and links only, never message contents. */
export interface AskarInventory {
  /** Record ids per record type, in the order the store returned them. */
  idsByCategory: Map<string, string[]>
  /** For every record type that points at a connection: each record's id and the connection it points at. */
  connectionLinks: Map<string, Array<{ id: string; connectionId?: string }>>
  mediations: Array<{ id: string; connectionId?: string; recipientKeys: string[] }>
  messages: Array<{ id: string; connectionId?: string; createdAt?: string; recipientKeys?: string[]; error?: string }>
  /** For every uniqueness rule of a target table: the ids of the records that hold each value. */
  uniqueValues: Array<UniqueRule & { idsByValue: Map<string, string[]> }>
}

/** Fields the target allows only one record of a type to hold the same values in. */
export interface UniqueRule {
  category: string
  fields: string[]
}

export interface StorageLayout {
  /** Record types the target has a Drizzle adapter for. */
  adapterCategories: ReadonlySet<string>
  connectionCategory: string
  mediationCategory: string
  /** Record types whose target table references the connection table, so they must be written after it. */
  connectionChildCategories: ReadonlySet<string>
  uniqueRules: readonly UniqueRule[]
  /** Record type mediator A used for queued messages. They go to the message queue, not to Drizzle. */
  messageCategory: string
}

export interface PlannedMessage {
  id: string
  connectionId: string
  receivedAt: Date
  recipientDids: string[]
}

export interface CategoryCount {
  category: string
  found: number
  excluded: number
  toMigrate: number
  destination: 'drizzle' | 'queue' | 'none'
}

export interface MigrationPlan {
  /** Record types to write to Drizzle, parents before the records that reference them. */
  recordCategories: string[]
  messages: PlannedMessage[]
  counts: CategoryCount[]
  /** Anything that would lose data or fail. The migration does not start while there is one. */
  problems: string[]
  /** Facts worth knowing that do not change what is migrated. */
  warnings: string[]
}

/**
 * Decides what the migration writes, and lists every record it could not carry over unchanged. Every such record
 * is a problem until the operator either fixes it at the source or leaves it out by name in the exclusions file.
 */
export function planMigration(
  inventory: AskarInventory,
  layout: StorageLayout,
  exclusions: MigrationExclusions
): MigrationPlan {
  const problems: string[] = []
  const warnings: string[] = []
  const excluded = (category: string, id: string) => exclusions.excludes(category, id)

  const idSets = new Map([...inventory.idsByCategory].map(([category, ids]) => [category, new Set(ids)]))

  for (const { category, id } of exclusions.listedRecords()) {
    if (!idSets.get(category)?.has(id)) {
      problems.push(`Exclusion '${category} ${id}' names a record that is not in the Askar store`)
    }
  }
  for (const category of exclusions.listedCategories()) {
    if (!inventory.idsByCategory.has(category)) {
      warnings.push(`Exclusion '${category} *' names a record type the Askar store does not hold`)
    }
  }

  if ((inventory.idsByCategory.get(layout.connectionCategory) ?? []).length === 0) {
    // Opening a store that does not exist creates an empty one, so a wrong store id or host would otherwise
    // "migrate" nothing and pass.
    problems.push(
      'The Askar store holds no connections: check that ASKAR__STORE_ID and ASKAR__DATABASE__* point at the old mediator store'
    )
  }

  const counts: CategoryCount[] = []
  const recordCategories: string[] = []
  for (const category of [...inventory.idsByCategory.keys()].sort()) {
    const ids = inventory.idsByCategory.get(category) ?? []
    const excludedCount = ids.filter((id) => excluded(category, id)).length
    const toMigrate = ids.length - excludedCount
    const destination =
      category === layout.messageCategory ? 'queue' : layout.adapterCategories.has(category) ? 'drizzle' : 'none'

    counts.push({ category, found: ids.length, excluded: excludedCount, toMigrate, destination })

    if (destination === 'none' && toMigrate > 0) {
      problems.push(
        `${toMigrate} record(s) of type '${category}' have no place in the target: add a Drizzle adapter for the type, or leave it out with '${category} *' in the exclusions file`
      )
    }
    if (destination === 'drizzle' && toMigrate > 0) recordCategories.push(category)
  }

  // Parents first: a record that references a connection can only be written after the connection.
  recordCategories.sort((a, b) => {
    const rank = (category: string) => (layout.connectionChildCategories.has(category) ? 1 : 0)
    return rank(a) - rank(b) || a.localeCompare(b)
  })

  const connectionIds = new Set(
    (inventory.idsByCategory.get(layout.connectionCategory) ?? []).filter(
      (id) => !excluded(layout.connectionCategory, id)
    )
  )

  for (const [category, links] of inventory.connectionLinks) {
    for (const { id, connectionId } of links) {
      if (excluded(category, id)) continue
      if (!connectionId) {
        problems.push(`${category} ${id} names no connection`)
      } else if (!connectionIds.has(connectionId)) {
        problems.push(
          `${category} ${id} points at connection ${connectionId}, which is ${describeMissing(connectionId)}`
        )
      }
    }
  }

  for (const { category, fields, idsByValue } of inventory.uniqueValues) {
    for (const allIds of idsByValue.values()) {
      if (allIds.length < 2) continue
      const ids = allIds.filter((id) => !excluded(category, id))
      if (ids.length > 1) {
        problems.push(
          `${category} ${ids.join(', ')} have the same ${fields.join(' and ')}, which the target allows only once: leave out all but one`
        )
      }
    }
  }

  const keysByConnection = new Map<string, Set<string>>()
  const mediationsByKey = new Map<string, string[]>()
  for (const mediation of inventory.mediations) {
    if (excluded(layout.mediationCategory, mediation.id) || !mediation.connectionId) continue
    const keys = keysByConnection.get(mediation.connectionId) ?? new Set<string>()
    for (const key of mediation.recipientKeys) {
      keys.add(key)
      const ids = mediationsByKey.get(key)
      if (ids) ids.push(mediation.id)
      else mediationsByKey.set(key, [mediation.id])
    }
    keysByConnection.set(mediation.connectionId, keys)
  }
  for (const [key, mediationIds] of mediationsByKey) {
    if (mediationIds.length > 1) {
      warnings.push(
        `Recipient key ${key} is in ${mediationIds.length} mediations (${mediationIds.join(', ')}); forwards to it fail on mediator A today and will fail the same way after the migration`
      )
    }
  }

  const messages: PlannedMessage[] = []
  for (const message of inventory.messages) {
    if (excluded(layout.messageCategory, message.id)) continue
    const label = `${layout.messageCategory} ${message.id}`

    if (message.error || !message.recipientKeys) {
      problems.push(`${label} cannot be read: ${message.error ?? 'no recipient keys'}`)
      continue
    }
    if (!message.connectionId) {
      problems.push(`${label} names no connection`)
      continue
    }
    if (!connectionIds.has(message.connectionId)) {
      problems.push(
        `${label} is queued for connection ${message.connectionId}, which is ${describeMissing(message.connectionId)}`
      )
      continue
    }
    const receivedAt = message.createdAt ? new Date(message.createdAt) : undefined
    if (!receivedAt || Number.isNaN(receivedAt.getTime())) {
      problems.push(`${label} has no valid creation time`)
      continue
    }

    messages.push({
      id: message.id,
      connectionId: message.connectionId,
      receivedAt,
      recipientDids: recipientDidsForQueuedMessage(
        message.recipientKeys,
        keysByConnection.get(message.connectionId) ?? new Set()
      ),
    })
  }
  // Oldest first, so each connection's messages keep their order in the queue.
  messages.sort((a, b) => a.receivedAt.getTime() - b.receivedAt.getTime() || a.id.localeCompare(b.id))

  return { recordCategories, messages, counts, problems, warnings }

  function describeMissing(connectionId: string) {
    return idSets.get(layout.connectionCategory)?.has(connectionId)
      ? 'left out in the exclusions file'
      : 'not in the Askar store'
  }
}
