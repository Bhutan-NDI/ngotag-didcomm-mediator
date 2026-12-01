import type { BaseRecord } from '@credo-ts/core'

type TagValue = string | boolean | string[]

/**
 * A record's tags in a form that compares equal across storage backends: keys sorted, empty values dropped and
 * array values sorted (Askar does not keep the order of array tags).
 */
export function normalizedTags(record: BaseRecord): Record<string, TagValue> {
  const tags = record.getTags() as Record<string, unknown>
  const normalized: Record<string, TagValue> = {}

  for (const key of Object.keys(tags).sort()) {
    const value = tags[key]
    if (value === undefined || value === null) continue
    if (Array.isArray(value)) {
      normalized[key] = value.map(String).sort()
    } else if (typeof value === 'boolean') {
      normalized[key] = value
    } else {
      normalized[key] = String(value)
    }
  }

  return normalized
}

/** Names the tags whose values differ between two records, or returns an empty list when they all match. */
export function differingTags(expected: BaseRecord, actual: BaseRecord): string[] {
  const a = normalizedTags(expected)
  const b = normalizedTags(actual)
  const keys = new Set([...Object.keys(a), ...Object.keys(b)])
  return [...keys].filter((key) => JSON.stringify(a[key]) !== JSON.stringify(b[key])).sort()
}
