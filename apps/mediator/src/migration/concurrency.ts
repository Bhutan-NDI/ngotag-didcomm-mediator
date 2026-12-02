/**
 * Runs `worker` for every item with at most `concurrency` calls in flight. Stops at the first failure and
 * rejects with it, after the calls already in flight have settled.
 */
export async function forEachWithConcurrency<T>(
  items: Iterable<T>,
  concurrency: number,
  worker: (item: T) => Promise<void>
): Promise<void> {
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw new Error(`Concurrency must be a positive integer, got ${concurrency}`)
  }

  const iterator = items[Symbol.iterator]()
  let failure: { error: unknown } | undefined

  const lane = async () => {
    while (!failure) {
      const next = iterator.next()
      if (next.done) return
      try {
        await worker(next.value)
      } catch (error) {
        failure ??= { error }
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, lane))
  if (failure) throw failure.error
}

/**
 * Reads MIGRATION__CONCURRENCY. Checked before anything is read or written, so a bad value cannot stop a run after it
 * has claimed the target, or let a check pass that the migration would then fail.
 */
export function parseConcurrency(value: string | undefined, fallback = 8): number {
  if (value === undefined) return fallback
  const concurrency = Number(value)
  if (value.trim() === '' || !Number.isInteger(concurrency) || concurrency < 1) {
    throw new Error(`MIGRATION__CONCURRENCY must be a positive integer, got '${value}'`)
  }
  return concurrency
}
