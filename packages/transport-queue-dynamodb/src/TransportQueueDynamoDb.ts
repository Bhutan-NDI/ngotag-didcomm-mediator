import { AgentContext, EventEmitter } from '@credo-ts/core'
import {
  AddMessageOptions,
  DidCommQueueTransportRepository,
  GetAvailableMessageCountOptions,
  QueuedDidCommMessage,
  RemoveMessagesOptions,
  TakeFromQueueOptions,
} from '@credo-ts/didcomm'
import { DynamoDbClientRepository, DynamoDbClientRepositoryOptions } from './client.js'
import { assertQueuedMessageFits } from './itemSize.js'

export type DynamoDbTransportQueueOptions = DynamoDbClientRepositoryOptions & {
  /**
   * @default 10
   */
  maximumMessageCount?: number
}

export class DidCommTransportQueueDynamoDb implements DidCommQueueTransportRepository {
  private client: DynamoDbClientRepository
  private maximumMessageCount: number

  private constructor(client: DynamoDbClientRepository, maximumMessageCount: number) {
    this.client = client
    this.maximumMessageCount = maximumMessageCount
  }

  public static async initialize(options: DynamoDbTransportQueueOptions) {
    const { maximumMessageCount = 10, ...clientOptions } = options
    if (!Number.isInteger(maximumMessageCount) || maximumMessageCount < 1) {
      throw new Error('maximumMessageCount must be a positive integer')
    }

    return new DidCommTransportQueueDynamoDb(
      await DynamoDbClientRepository.initialize(clientOptions),
      maximumMessageCount
    )
  }

  public async getAvailableMessageCount(
    _agentContext: AgentContext,
    { connectionId, recipientDid }: GetAvailableMessageCountOptions
  ): Promise<number> {
    return await this.client.getMessageCount(connectionId, recipientDid, this.maximumMessageCount)
  }

  public async takeFromQueue(
    _agentContext: AgentContext,
    options: TakeFromQueueOptions
  ): Promise<Array<QueuedDidCommMessage>> {
    return await this.client.getMessages(options)
  }

  /**
   * Throws `QueuedMessageTooLargeError` when `addMessage` would refuse the message for its size. It reads
   * nothing and writes nothing, so a caller can refuse an over-size message before it accepts it. Without a
   * `connectionId` (not known before the message is handled) an allowance is counted for it.
   */
  public assertMessageFits(
    options: Pick<AddMessageOptions, 'recipientDids' | 'payload'> & {
      connectionId?: string
      telemetry?: Record<string, string>
    }
  ): void {
    assertQueuedMessageFits({
      connectionId: options.connectionId,
      recipientDids: options.recipientDids,
      encryptedMessage: options.payload,
      telemetry: options.telemetry,
    })
  }

  /** See `DynamoDbClientRepository.createMessageId`. */
  public createMessageId(receivedAt: Date): string {
    return this.client.createMessageId(receivedAt)
  }

  /**
   * Besides Credo's options, takes `messageId` (from `createMessageId`) and `claimedUntil`, to write the message
   * already claimed (see `AddQueuedMessageOptions`), and `announce: false` to skip the `DidCommMessageQueued` event,
   * for a caller that delivers the message itself.
   */
  public async addMessage(
    agentContext: AgentContext,
    options: AddMessageOptions & {
      telemetry?: Record<string, string>
      messageId?: string
      claimedUntil?: number
      announce?: boolean
    }
  ): Promise<string> {
    const id = await this.client.addMessage({
      ...options,
      encryptedMessage: options.payload,
    })

    if (options.announce !== false) this.emitMessageQueuedEvent(agentContext, options.connectionId)

    return id
  }

  /**
   * Gives back claims that `takeFromQueue` made, before they lapse (see `DynamoDbClientRepository.releaseHeldClaims`).
   * Each message `takeFromQueue` returns carries its `claimedUntil`. Resolves with the number of claims released.
   */
  public async releaseClaims(
    _agentContext: AgentContext,
    options: {
      connectionId: string
      claims: Array<{ messageId: string; recipientDids: string[]; claimedUntil: number }>
    }
  ): Promise<number> {
    return await this.client.releaseHeldClaims(options)
  }

  public async removeMessages(_agentContext: AgentContext, options: RemoveMessagesOptions): Promise<void> {
    await this.client.removeMessages({
      connectionId: options.connectionId,
      messageIds: options.messageIds,
    })
  }

  public async shutdown(): Promise<void> {
    this.client.shutdown()
  }

  private emitMessageQueuedEvent(agentContext: AgentContext, connectionId: string) {
    const eventEmitter = agentContext.resolve(EventEmitter)

    // NOTE: we can't import from the mediator repo. We might need a core repo
    // For now we just don't type it
    eventEmitter.emit(agentContext, {
      type: 'DidCommMessageQueued',
      payload: {
        connectionId,
      },
    })
  }
}
