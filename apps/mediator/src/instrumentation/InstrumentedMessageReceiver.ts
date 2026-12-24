import { AgentContextProvider, InjectionSymbols, inject, injectable, type Logger } from '@credo-ts/core'
import {
  DidCommConnectionService,
  DidCommDispatcher,
  DidCommEnvelopeService,
  DidCommMessageHandlerRegistry,
  DidCommMessageReceiver,
  DidCommMessageSender,
  DidCommTransportService,
} from '@credo-ts/didcomm'

import {
  getJweFingerprint,
  getWebSocketTelemetryContext,
  hashIdentifier,
  instrumentOperation,
  messageProcessDuration,
  SpanKind,
  withExtractedTelemetryContext,
} from '../telemetry/api.js'
import { HttpAdmissionSession } from '../transports/AdmissionHttpInboundTransport.js'
import { KeyedTaskQueue, messageOrderKey, TaskLimit } from '../transports/messageOrder.js'

/**
 * Every message needs the database several times, and the database pools have 10 connections each. Askar gives up on a
 * connection after 30 seconds and the message is then lost, so a burst has to wait here and not at the pool.
 */
const MAX_MESSAGES_IN_FLIGHT = 50

@injectable()
export class InstrumentedMessageReceiver extends DidCommMessageReceiver {
  private readonly messageOrder = new KeyedTaskQueue()
  private readonly messagesInFlight = new TaskLimit(MAX_MESSAGES_IN_FLIGHT)

  public constructor(
    envelopeService: DidCommEnvelopeService,
    transportService: DidCommTransportService,
    messageSender: DidCommMessageSender,
    connectionService: DidCommConnectionService,
    dispatcher: DidCommDispatcher,
    messageHandlerRegistry: DidCommMessageHandlerRegistry,
    @inject(InjectionSymbols.AgentContextProvider) agentContextProvider: AgentContextProvider,
    @inject(InjectionSymbols.Logger) logger: Logger
  ) {
    super(
      envelopeService,
      transportService,
      messageSender,
      connectionService,
      dispatcher,
      messageHandlerRegistry,
      agentContextProvider,
      logger
    )
  }

  /**
   * Credo hands messages over side by side (`processDidCommMessagesConcurrently`); the messages of one connection
   * still wait for each other here, before their connection is looked up. See {@link messageOrderKey}. A message that
   * waits for its connection's previous one does not take up one of the places in flight.
   */
  public override async receiveMessage(
    inboundMessage: unknown,
    options?: Parameters<DidCommMessageReceiver['receiveMessage']>[1]
  ): Promise<void> {
    try {
      await this.messageOrder.run(messageOrderKey(inboundMessage), () =>
        this.messagesInFlight.run(() => this.processMessage(inboundMessage, options))
      )
    } catch (error) {
      // Does nothing when the request was already answered.
      if (options?.session instanceof HttpAdmissionSession) options.session.refuse(500, 'Error processing message')
      throw error
    }
  }

  private async processMessage(
    inboundMessage: unknown,
    options?: Parameters<DidCommMessageReceiver['receiveMessage']>[1]
  ): Promise<void> {
    const transport = options?.session?.type?.toLowerCase() ?? 'internal'
    const fingerprint = getJweFingerprint(inboundMessage)
    const telemetry = transport === 'websocket' ? getWebSocketTelemetryContext(options?.session) : undefined

    await withExtractedTelemetryContext(telemetry, () =>
      instrumentOperation('didcomm.message.process', {
        span: {
          kind: SpanKind.CONSUMER,
          attributes: {
            'messaging.system': 'didcomm',
            'messaging.operation.name': 'process',
            'messaging.operation.type': 'process',
            'didcomm.transport': transport,
            'didcomm.encrypted': fingerprint !== undefined,
            'didcomm.message.fingerprint': fingerprint,
            'didcomm.connection.id_hash': hashIdentifier(options?.connection?.id),
          },
        },
        callback: async () => super.receiveMessage(inboundMessage, options),
        record: (outcome, elapsed) => messageProcessDuration.record(elapsed, { transport, outcome }),
      })
    )
  }
}
