import { verkeyToDidKey } from '@credo-ts/core'
import { describe, expect, it } from 'vitest'
import { MigrationExclusions } from './exclusions.js'
import { type AskarInventory, planMigration, type StorageLayout } from './plan.js'
import { randomVerkey } from './testUtils.js'

const layout: StorageLayout = {
  adapterCategories: new Set(['ConnectionRecord', 'MediationRecord', 'DidRecord', 'PushNotificationsFcmRecord']),
  connectionCategory: 'ConnectionRecord',
  mediationCategory: 'MediationRecord',
  connectionChildCategories: new Set(['MediationRecord', 'PushNotificationsFcmRecord']),
  uniqueRules: [{ category: 'ConnectionRecord', fields: ['threadId'] }],
  messageCategory: 'MessageRecord',
}

function inventory(overrides: Partial<AskarInventory> = {}): AskarInventory {
  return {
    idsByCategory: new Map([
      // Storage order puts a mediation before its connection, as it can in a real store.
      ['MediationRecord', ['m1']],
      ['ConnectionRecord', ['c1']],
      ['DidRecord', ['d1']],
    ]),
    connectionLinks: new Map([['MediationRecord', [{ id: 'm1', connectionId: 'c1' }]]]),
    mediations: [{ id: 'm1', connectionId: 'c1', recipientKeys: [] }],
    messages: [],
    uniqueValues: [],
    ...overrides,
  }
}

describe('planMigration', () => {
  it('writes connections and other parents before the records that reference a connection', () => {
    const plan = planMigration(inventory(), layout, MigrationExclusions.none())
    expect(plan.problems).toEqual([])
    expect(plan.recordCategories).toEqual(['ConnectionRecord', 'DidRecord', 'MediationRecord'])
  })

  it('refuses a store with no connections, which is what a wrong store id or host opens', () => {
    const empty = inventory({
      idsByCategory: new Map([['DidRecord', ['d1']]]),
      connectionLinks: new Map(),
      mediations: [],
    })
    expect(planMigration(empty, layout, MigrationExclusions.none()).problems).toEqual([
      expect.stringContaining('The Askar store holds no connections'),
    ])
  })

  it('reports a record whose connection is missing, and accepts it once it is left out by name', () => {
    const orphaned = inventory({
      connectionLinks: new Map([['MediationRecord', [{ id: 'm1', connectionId: 'gone' }]]]),
    })

    expect(planMigration(orphaned, layout, MigrationExclusions.none()).problems).toEqual([
      'MediationRecord m1 points at connection gone, which is not in the Askar store',
    ])

    const plan = planMigration(orphaned, layout, MigrationExclusions.parse('MediationRecord m1'))
    expect(plan.problems).toEqual([])
    expect(plan.counts.find((count) => count.category === 'MediationRecord')).toMatchObject({
      found: 1,
      excluded: 1,
      toMigrate: 0,
    })
    expect(plan.recordCategories).not.toContain('MediationRecord')
  })

  it('treats leaving out a connection as a problem for every record that still points at it', () => {
    const plan = planMigration(inventory(), layout, MigrationExclusions.parse('ConnectionRecord c1'))
    expect(plan.problems).toEqual([
      'MediationRecord m1 points at connection c1, which is left out in the exclusions file',
    ])
  })

  it('reports records the target would refuse as duplicates, until all but one are left out by name', () => {
    const repeated = inventory({
      idsByCategory: new Map([['ConnectionRecord', ['c1', 'c2', 'c3']]]),
      connectionLinks: new Map(),
      mediations: [],
      uniqueValues: [
        {
          category: 'ConnectionRecord',
          fields: ['threadId'],
          idsByValue: new Map([
            ['["t1"]', ['c1', 'c2']],
            ['["t2"]', ['c3']],
          ]),
        },
      ],
    })

    expect(planMigration(repeated, layout, MigrationExclusions.none()).problems).toEqual([
      'ConnectionRecord c1, c2 have the same threadId, which the target allows only once: leave out all but one',
    ])
    expect(planMigration(repeated, layout, MigrationExclusions.parse('ConnectionRecord c2')).problems).toEqual([])
  })

  it('reports a record type with no place in the target instead of skipping it', () => {
    const withUnknown = inventory()
    withUnknown.idsByCategory.set('LegacyRecord', ['x1', 'x2'])

    expect(planMigration(withUnknown, layout, MigrationExclusions.none()).problems).toEqual([
      expect.stringContaining("2 record(s) of type 'LegacyRecord' have no place in the target"),
    ])
    expect(planMigration(withUnknown, layout, MigrationExclusions.parse('LegacyRecord *')).problems).toEqual([])
  })

  it('reports an exclusion that names no record, so a typo cannot hide a decision', () => {
    expect(planMigration(inventory(), layout, MigrationExclusions.parse('MediationRecord m9')).problems).toEqual([
      "Exclusion 'MediationRecord m9' names a record that is not in the Askar store",
    ])
  })

  it('plans queued messages oldest first, routed to the keys of their mediation', () => {
    const [routed, removed] = [randomVerkey(), randomVerkey()]
    const plan = planMigration(
      inventory({
        idsByCategory: new Map([
          ['ConnectionRecord', ['c1']],
          ['MessageRecord', ['new', 'old']],
        ]),
        connectionLinks: new Map(),
        mediations: [{ id: 'm1', connectionId: 'c1', recipientKeys: [routed] }],
        messages: [
          { id: 'new', connectionId: 'c1', createdAt: '2026-07-01T10:00:00.000Z', recipientKeys: [routed, removed] },
          { id: 'old', connectionId: 'c1', createdAt: '2026-07-01T09:00:00.000Z', recipientKeys: [removed] },
        ],
      }),
      layout,
      MigrationExclusions.none()
    )

    expect(plan.problems).toEqual([])
    expect(plan.messages.map((message) => [message.id, message.recipientDids])).toEqual([
      ['old', [verkeyToDidKey(removed)]],
      ['new', [verkeyToDidKey(routed)]],
    ])
  })

  it('reports queued messages it cannot deliver', () => {
    const plan = planMigration(
      inventory({
        idsByCategory: new Map([
          ['ConnectionRecord', ['c1']],
          ['MessageRecord', ['a', 'b', 'c']],
        ]),
        connectionLinks: new Map(),
        mediations: [],
        messages: [
          { id: 'a', connectionId: 'gone', createdAt: '2026-07-01T09:00:00.000Z', recipientKeys: [randomVerkey()] },
          { id: 'b', connectionId: 'c1', error: 'Message has no protected header' },
          { id: 'c', connectionId: 'c1', recipientKeys: [randomVerkey()] },
        ],
      }),
      layout,
      MigrationExclusions.none()
    )

    expect(plan.messages).toEqual([])
    expect(plan.problems).toEqual([
      'MessageRecord a is queued for connection gone, which is not in the Askar store',
      'MessageRecord b cannot be read: Message has no protected header',
      'MessageRecord c has no valid creation time',
    ])
  })

  it('warns about a recipient key shared by two mediations without blocking', () => {
    const key = randomVerkey()
    const plan = planMigration(
      inventory({
        idsByCategory: new Map([
          ['ConnectionRecord', ['c1', 'c2']],
          ['MediationRecord', ['m1', 'm2']],
        ]),
        connectionLinks: new Map([
          [
            'MediationRecord',
            [
              { id: 'm1', connectionId: 'c1' },
              { id: 'm2', connectionId: 'c2' },
            ],
          ],
        ]),
        mediations: [
          { id: 'm1', connectionId: 'c1', recipientKeys: [key] },
          { id: 'm2', connectionId: 'c2', recipientKeys: [key] },
        ],
      }),
      layout,
      MigrationExclusions.none()
    )

    expect(plan.problems).toEqual([])
    expect(plan.warnings).toEqual([expect.stringContaining(`Recipient key ${key} is in 2 mediations`)])
  })
})
