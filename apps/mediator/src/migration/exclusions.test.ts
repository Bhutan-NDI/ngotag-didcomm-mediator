import { describe, expect, it } from 'vitest'
import { MigrationExclusions } from './exclusions.js'

describe('MigrationExclusions', () => {
  it('reads single records, whole record types, comments and blank lines', () => {
    const exclusions = MigrationExclusions.parse(`
      # decided on review
      MediationRecord 1234   # connection deleted in 2024
      LegacyRecord *
    `)

    expect(exclusions.excludes('MediationRecord', '1234')).toBe(true)
    expect(exclusions.excludes('MediationRecord', '5678')).toBe(false)
    expect(exclusions.excludes('LegacyRecord', 'anything')).toBe(true)
    expect(exclusions.listedRecords()).toEqual([{ category: 'MediationRecord', id: '1234' }])
    expect(exclusions.listedCategories()).toEqual(['LegacyRecord'])
  })

  it('refuses a line it cannot read rather than guessing', () => {
    expect(() => MigrationExclusions.parse('MediationRecord')).toThrow(/entry 1/)
    expect(() => MigrationExclusions.parse('MediationRecord 1 2')).toThrow(/entry 1/)
  })

  it('accepts ; as a line end, for an environment variable', () => {
    const exclusions = MigrationExclusions.parse('MediationRecord 1234 # deleted;LegacyRecord *')
    expect(exclusions.excludes('MediationRecord', '1234')).toBe(true)
    expect(exclusions.excludesCategory('LegacyRecord')).toBe(true)
  })

  it('leaves nothing out by default', () => {
    expect(MigrationExclusions.none().isEmpty).toBe(true)
  })
})
