import type { AgentContext } from '@credo-ts/core'
import type { DidCommEncryptedMessage, DidCommQueueTransportRepository } from '@credo-ts/didcomm'
import type { PlannedMessage } from './plan.js'

/** Where migrated queued messages go: the message queue the new mediator delivers from. */
export interface MigrationMessageQueue {
  add(message: PlannedMessage, payload: DidCommEncryptedMessage): Promise<void>
  availableCount(connectionId: string): Promise<number>
}

export class QueueTransportMessageQueue implements MigrationMessageQueue {
  public constructor(
    private readonly queue: DidCommQueueTransportRepository,
    private readonly agentContext: AgentContext
  ) {}

  public async add(message: PlannedMessage, payload: DidCommEncryptedMessage) {
    await this.queue.addMessage(this.agentContext, {
      connectionId: message.connectionId,
      recipientDids: message.recipientDids,
      payload,
      receivedAt: message.receivedAt,
    })
  }

  public async availableCount(connectionId: string) {
    return await this.queue.getAvailableMessageCount(this.agentContext, { connectionId })
  }
}
