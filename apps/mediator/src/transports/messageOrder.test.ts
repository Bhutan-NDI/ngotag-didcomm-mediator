import { describe, expect, test } from 'vitest'
import { KeyedTaskQueue, messageOrderKey, TaskLimit } from './messageOrder.js'

const envelope = (alg: string, ...kids: string[]) => ({
  protected: Buffer.from(JSON.stringify({ alg, recipients: kids.map((kid) => ({ header: { kid } })) })).toString(
    'base64url'
  ),
  iv: '',
  ciphertext: '',
  tag: '',
})

describe('messageOrderKey', () => {
  test('is the key a message with a sender is packed for', () => {
    expect(messageOrderKey(envelope('Authcrypt', 'key-a'))).toBe('key-a')
    expect(messageOrderKey(envelope('Authcrypt', 'key-a', 'key-b'))).toBe('key-a key-b')
  })

  test('is absent for a message without a sender, such as a forward', () => {
    expect(messageOrderKey(envelope('Anoncrypt', 'routing-key'))).toBeUndefined()
  })

  test.each([
    undefined,
    null,
    'text',
    {},
    { protected: 1 },
    { protected: 'not json' },
    { protected: Buffer.from('{"alg":"Authcrypt"}').toString('base64url') },
  ])('is absent for a malformed envelope: %j', (message) => {
    expect(messageOrderKey(message)).toBeUndefined()
  })
})

describe('KeyedTaskQueue', () => {
  const gate = () => {
    let open = () => {}
    const opened = new Promise<void>((resolve) => {
      open = resolve
    })
    return { open: () => open(), opened }
  }

  test('runs the tasks of one key in order and those of other keys meanwhile', async () => {
    const queue = new KeyedTaskQueue()
    const first = gate()
    const done: string[] = []
    const a1 = queue.run('a', async () => {
      await first.opened
      done.push('a1')
    })
    const a2 = queue.run('a', async () => void done.push('a2'))
    await queue.run('b', async () => void done.push('b'))
    await queue.run(undefined, async () => void done.push('no key'))
    expect(done).toEqual(['b', 'no key'])

    first.open()
    await Promise.all([a1, a2])
    expect(done).toEqual(['b', 'no key', 'a1', 'a2'])
    expect(queue.size).toBe(0)
  })

  test('a failed task gives its caller the error and does not stop the next one', async () => {
    const queue = new KeyedTaskQueue()
    const failed = queue.run('a', async () => {
      throw new Error('broken')
    })
    const next = queue.run('a', async () => 'handled')
    await expect(failed).rejects.toThrow('broken')
    await expect(next).resolves.toBe('handled')
    expect(queue.size).toBe(0)
  })
})

describe('TaskLimit', () => {
  test('never runs more than the limit, starts the rest in order, and survives failures', async () => {
    const limit = new TaskLimit(3)
    const started: number[] = []
    let running = 0
    let most = 0
    const results = await Promise.allSettled(
      Array.from({ length: 20 }, (_, i) =>
        limit.run(async () => {
          started.push(i)
          most = Math.max(most, ++running)
          await new Promise((resolve) => setTimeout(resolve, 1))
          running--
          if (i % 4 === 0) throw new Error(`task ${i}`)
          return i
        })
      )
    )

    expect(most).toBe(3)
    expect(started).toEqual(Array.from({ length: 20 }, (_, i) => i))
    expect(results.filter((result) => result.status === 'rejected')).toHaveLength(5)
    // Every place was given back.
    await expect(Promise.all([1, 2, 3].map((n) => limit.run(async () => n)))).resolves.toEqual([1, 2, 3])
  })
})
