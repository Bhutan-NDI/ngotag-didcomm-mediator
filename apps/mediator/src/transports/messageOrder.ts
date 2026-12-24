/**
 * Which messages have to be handled in the order they arrived.
 *
 * The mediator handles messages side by side, but the messages of one connection depend on each other: a keylist
 * update reads the mediation's keys, changes them and writes them back, and a message sent right after the
 * handshake needs the connection the handshake stores. Those messages name their sender (Authcrypt) and are packed
 * for the key the mediator uses with that connection, which the envelope shows without decrypting it. The first
 * message of a handshake is packed for the invitation's key instead, so wallets that use the same invitation wait
 * for each other there.
 *
 * A forward has no sender (Anoncrypt) and changes nothing but the queue, so it waits for nobody: `undefined`.
 */
export function messageOrderKey(message: unknown): string | undefined {
  const encoded = (message as { protected?: unknown } | null | undefined)?.protected
  if (typeof encoded !== 'string') return undefined

  try {
    const header = JSON.parse(Buffer.from(encoded, 'base64url').toString('utf8'))
    if (header.alg !== 'Authcrypt') return undefined
    return header.recipients.map((recipient: { header: { kid: string } }) => recipient.header.kid).join(' ')
  } catch {
    // A malformed envelope is the receiver's to report.
    return undefined
  }
}

/** Runs the tasks of one key one after the other, in the order they were given, and those of different keys side by side. */
export class KeyedTaskQueue {
  private readonly tails = new Map<string, Promise<unknown>>()

  public async run<T>(key: string | undefined, task: () => Promise<T>): Promise<T> {
    if (key === undefined) return await task()

    const previous = this.tails.get(key)
    // A failed task must not stop the ones behind it; its own caller gets the error.
    const current = previous ? previous.then(task, task) : task()
    this.tails.set(key, current)
    try {
      return await current
    } finally {
      if (this.tails.get(key) === current) this.tails.delete(key)
    }
  }

  /** The number of keys with a task running or waiting. */
  public get size(): number {
    return this.tails.size
  }
}

/** Runs at most `max` tasks at the same time. The others wait and start in the order they were given. */
export class TaskLimit {
  private readonly waiting: Array<() => void> = []
  private running = 0

  public constructor(private readonly max: number) {}

  public async run<T>(task: () => Promise<T>): Promise<T> {
    // A finished task hands its place to the next one waiting, so `running` stays the same and nobody cuts in.
    if (this.running < this.max) this.running++
    else await new Promise<void>((resolve) => this.waiting.push(resolve))

    try {
      return await task()
    } finally {
      const next = this.waiting.shift()
      if (next) next()
      else this.running--
    }
  }
}
