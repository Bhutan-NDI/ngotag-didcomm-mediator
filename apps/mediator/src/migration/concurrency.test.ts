import { describe, expect, it } from 'vitest'
import { forEachWithConcurrency, parseConcurrency } from './concurrency.js'

describe('forEachWithConcurrency', () => {
  it('handles every item with no more than the given number in flight', async () => {
    let inFlight = 0
    let peak = 0
    const seen: number[] = []

    await forEachWithConcurrency([1, 2, 3, 4, 5, 6, 7], 3, async (item) => {
      inFlight++
      peak = Math.max(peak, inFlight)
      await new Promise((resolve) => setTimeout(resolve, 5))
      seen.push(item)
      inFlight--
    })

    expect(seen.sort()).toEqual([1, 2, 3, 4, 5, 6, 7])
    expect(peak).toBe(3)
  })

  it('stops taking new items after a failure and rethrows it', async () => {
    const started: number[] = []
    await expect(
      forEachWithConcurrency([1, 2, 3, 4, 5], 1, async (item) => {
        started.push(item)
        if (item === 2) throw new Error('boom')
      })
    ).rejects.toThrow('boom')
    expect(started).toEqual([1, 2])
  })
})

describe('parseConcurrency', () => {
  it('uses the default when the value is not set', () => {
    expect(parseConcurrency(undefined)).toBe(8)
  })

  it('accepts a positive integer', () => {
    expect(parseConcurrency('16')).toBe(16)
  })

  it.each(['', ' ', '0', '-1', '2.5', 'abc'])("refuses '%s'", (value) => {
    expect(() => parseConcurrency(value)).toThrow('MIGRATION__CONCURRENCY must be a positive integer')
  })
})
