import { AgentContext, EventEmitter, RecordNotFoundError, utils } from '@credo-ts/core'
import type {
  AddMessageOptions,
  DidCommQueueTransportRepository,
  GetAvailableMessageCountOptions,
  QueuedDidCommMessage,
  RemoveMessagesOptions,
  TakeFromQueueOptions,
} from '@credo-ts/didcomm'
import { DidcommMessageQueuedEvent, MediatorEventTypes } from '../events.js'
import type { TelemetryCarrier } from '../telemetry/api.js'
import { assertValidClaimTtl, DEFAULT_MESSAGE_CLAIM_TTL_MS } from './claim.js'
import type { MessageClaimLock } from './MessageClaimLock.js'
import { MessageRecord } from './MessageRecord.js'
import { MessageRepository } from './MessageRepository.js'

export interface StorageServiceMessageQueueOptions {
  claimTtlMs?: number
  /** Cross-instance claim arbiter. Without it, claims only hold within this instance. */
  claimLock?: MessageClaimLock
}

export class StorageServiceMessageQueue implements DidCommQueueTransportRepository {
  private readonly claimTtlMs: number
  private readonly claimLock?: MessageClaimLock

  // Tail of the in-flight take per connection, so this instance's read-then-claim never interleaves.
  private readonly connectionTakeQueues = new Map<string, Promise<void>>()

  public constructor(options: StorageServiceMessageQueueOptions = {}) {
    this.claimTtlMs = options.claimTtlMs ?? DEFAULT_MESSAGE_CLAIM_TTL_MS
    assertValidClaimTtl(this.claimTtlMs)
    this.claimLock = options.claimLock
  }

  // Aggregate queue-depth stats for OpenTelemetry observable gauges.
  public async getQueueStats(agentContext: AgentContext) {
    const messageRepository = agentContext.resolve(MessageRepository)
    return messageRepository.getQueueStats(agentContext)
  }

  public async getAvailableMessageCount(agentContext: AgentContext, options: GetAvailableMessageCountOptions) {
    const { connectionId } = options

    const messageRepository = agentContext.resolve(MessageRepository)
    const messageRecords = await messageRepository.findByConnectionId(agentContext, connectionId)

    const now = Date.now()
    const availableCount = messageRecords.filter((messageRecord) => !messageRecord.isClaimed(now)).length

    agentContext.config.logger.debug(
      `Found ${availableCount} available messages for connection ${connectionId} (of total ${messageRecords.length})`
    )

    return availableCount
  }

  public async takeFromQueue(
    agentContext: AgentContext,
    options: TakeFromQueueOptions
  ): Promise<QueuedDidCommMessage[]> {
    const { connectionId } = options

    return this.serializePerConnection(`${agentContext.contextCorrelationId}:${connectionId}`, () =>
      this.claimFromQueue(agentContext, options)
    )
  }

  private async claimFromQueue(
    agentContext: AgentContext,
    options: TakeFromQueueOptions
  ): Promise<QueuedDidCommMessage[]> {
    const { connectionId, limit, deleteMessages } = options

    const messageRepository = agentContext.resolve(MessageRepository)
    const messageRecords = await messageRepository.findByConnectionId(agentContext, connectionId)

    // Both pickup versions skip messages another delivery holds.
    const now = Date.now()
    const availableRecords = messageRecords.filter((messageRecord) => !messageRecord.isClaimed(now))

    const messagesToTake = limit ?? availableRecords.length
    agentContext.config.logger.debug(
      `Taking ${messagesToTake} messages from queue for connection ${connectionId} (of ${
        availableRecords.length
      } available, ${messageRecords.length} total) with deleteMessages=${String(deleteMessages)}`
    )

    // One deadline for the lock and the record, so both lapse at the same instant.
    const claimedUntil = now + this.claimTtlMs
    const wonRecords = await this.lockRecords(availableRecords, messagesToTake, claimedUntil)

    let messageRecordsToReturn: MessageRecord[]
    try {
      if (deleteMessages) {
        messageRecordsToReturn = await this.keepExisting(wonRecords, (messageRecord) =>
          messageRepository.deleteById(agentContext, messageRecord.id)
        )
      } else {
        messageRecordsToReturn = await this.keepExisting(wonRecords, (messageRecord) => {
          messageRecord.claimedUntil = claimedUntil
          return messageRepository.update(agentContext, messageRecord)
        })
      }
    } catch (error) {
      // Release what this take won, so a failed take does not hide those messages until the lease lapses.
      await this.releaseFailedTake(agentContext, wonRecords, deleteMessages ? undefined : claimedUntil)
      throw error
    }

    const queuedMessages = messageRecordsToReturn.map((messageRecord) => ({
      id: messageRecord.id,
      receivedAt: messageRecord.createdAt,
      encryptedMessage: messageRecord.message,
      telemetry: messageRecord.telemetry,
      // The claim this take holds, so a caller can give it back early (see releaseClaims).
      ...(deleteMessages ? {} : { claimedUntil }),
    }))

    return queuedMessages
  }

  /**
   * Gives back claims that `takeFromQueue` made, before they lapse, so their messages can be taken again at once:
   * for example when the live session they were sent to has closed before the recipient acknowledged them. A claim
   * is released only while the record still holds the given claimedUntil, so a newer claim is never dropped.
   * Resolves with the number of claims released.
   */
  public async releaseClaims(
    agentContext: AgentContext,
    options: { connectionId: string; claims: Array<{ messageId: string; claimedUntil: number }> }
  ): Promise<number> {
    const { connectionId, claims } = options
    if (claims.length === 0) return 0

    // In line with this instance's takes for the connection, so a release never interleaves with a take's read-then-claim.
    return this.serializePerConnection(`${agentContext.contextCorrelationId}:${connectionId}`, async () => {
      const messageRepository = agentContext.resolve(MessageRepository)
      const results = await Promise.allSettled(
        claims.map(async ({ messageId, claimedUntil }) => {
          const record = await messageRepository.findById(agentContext, messageId)
          // Acknowledged since, or claimed again by a newer take: nothing of ours to release.
          if (!record || record.claimedUntil !== claimedUntil) return undefined
          record.claimedUntil = undefined
          await messageRepository.update(agentContext, record)
          return record.id
        })
      )
      const releasedIds = results.flatMap((result) =>
        result.status === 'fulfilled' && result.value !== undefined ? [result.value] : []
      )
      for (const result of results) {
        if (result.status === 'rejected' && !(result.reason instanceof RecordNotFoundError)) {
          agentContext.config.logger.warn('Unable to release a message claim; it lapses after the claim TTL', {
            connectionId,
            error: result.reason,
          })
        }
      }

      try {
        await this.claimLock?.release(releasedIds)
      } catch (error) {
        agentContext.config.logger.warn('Unable to release message claim locks; they lapse after the claim TTL', {
          error,
        })
      }
      return releasedIds.length
    })
  }

  /** Takes up to count records, in queue order, that the claim lock grants to this instance. */
  private async lockRecords(records: MessageRecord[], count: number, claimedUntil: number): Promise<MessageRecord[]> {
    if (!this.claimLock) return records.slice(0, count)

    const won: MessageRecord[] = []
    for (let start = 0; start < records.length && won.length < count; ) {
      const batch = records.slice(start, start + count - won.length)
      start += batch.length
      const results = await this.claimLock.tryClaim(
        batch.map((record) => record.id),
        claimedUntil
      )
      won.push(...batch.filter((_, index) => results[index]))
    }
    return won
  }

  /** Best effort: clears record claims this take wrote (when claimedUntil is given) and its lock keys. */
  private async releaseFailedTake(agentContext: AgentContext, records: MessageRecord[], claimedUntil?: number) {
    const messageRepository = agentContext.resolve(MessageRepository)
    if (claimedUntil !== undefined) {
      await Promise.allSettled(
        records
          .filter((record) => record.claimedUntil === claimedUntil)
          .map((record) => {
            record.claimedUntil = undefined
            return messageRepository.update(agentContext, record)
          })
      )
    }

    try {
      await this.claimLock?.release(records.map((record) => record.id))
    } catch (error) {
      agentContext.config.logger.warn('Unable to release message claim locks; they lapse after the claim TTL', {
        error,
      })
    }
  }

  /** Applies write to each record, dropping records acknowledged (deleted) since they were read. */
  private async keepExisting(
    records: MessageRecord[],
    write: (record: MessageRecord) => Promise<unknown>
  ): Promise<MessageRecord[]> {
    const results = await Promise.allSettled(records.map(write))
    const failure = results.find(
      (result) => result.status === 'rejected' && !(result.reason instanceof RecordNotFoundError)
    )
    if (failure?.status === 'rejected') throw failure.reason
    return records.filter((_, index) => results[index].status === 'fulfilled')
  }

  private async serializePerConnection<T>(key: string, task: () => Promise<T>): Promise<T> {
    const previous = this.connectionTakeQueues.get(key) ?? Promise.resolve()
    const result = previous.then(task)
    const tail = result.then(
      () => undefined,
      () => undefined
    )
    this.connectionTakeQueues.set(key, tail)

    try {
      return await result
    } finally {
      // Drop the entry once nothing is queued behind this take, so the map does not grow per connection.
      if (this.connectionTakeQueues.get(key) === tail) {
        this.connectionTakeQueues.delete(key)
      }
    }
  }

  /** The id `addMessage` gives a message; a caller that needs it before the write completes passes it back. */
  public createMessageId(_receivedAt: Date): string {
    return utils.uuid()
  }

  /**
   * Besides Credo's options, takes `messageId` (from `createMessageId`) and `claimedUntil`, to write the message
   * already claimed, as if a take had claimed it: for a caller that delivers it itself while it is written. Such a
   * caller passes `announce: false` to skip the queued-message event.
   */
  public async addMessage(
    agentContext: AgentContext,
    options: AddMessageOptions & {
      telemetry?: TelemetryCarrier
      messageId?: string
      claimedUntil?: number
      announce?: boolean
    }
  ) {
    const { connectionId, payload, telemetry, claimedUntil } = options

    agentContext.config.logger.debug('Adding message to pickup queue')

    const messageRepository = agentContext.resolve(MessageRepository)

    const id = options.messageId ?? this.createMessageId(options.receivedAt ?? new Date())
    const record = new MessageRecord({
      id,
      connectionId,
      message: payload,
      telemetry,
    })
    record.claimedUntil = claimedUntil
    await messageRepository.save(agentContext, record)

    if (options.announce !== false) this.emitMessageQueuedEvent(agentContext, connectionId)

    return id
  }

  public async removeMessages(agentContext: AgentContext, options: RemoveMessagesOptions) {
    const { messageIds } = options

    agentContext.config.logger.debug(`Removing message ids ${messageIds}`)
    const messageRepository = agentContext.resolve(MessageRepository)

    const deletePromises = messageIds.map((messageId) => messageRepository.deleteById(agentContext, messageId))

    await Promise.all(deletePromises)
  }

  private emitMessageQueuedEvent(agentContext: AgentContext, connectionId: string) {
    const eventEmitter = agentContext.resolve(EventEmitter)
    eventEmitter.emit<DidcommMessageQueuedEvent>(agentContext, {
      type: MediatorEventTypes.DidCommMessageQueued,
      payload: {
        connectionId,
      },
    })
  }
}
