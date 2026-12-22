import { createServer } from 'node:net'
import {
  Agent,
  type AgentContext,
  type DependencyManager,
  injectable,
  type Module,
  TypedArrayEncoder,
  utils,
} from '@credo-ts/core'
import {
  type DidCommEncryptedMessage,
  DidCommEnvelopeService,
  DidCommEventTypes,
  DidCommForwardMessage,
  DidCommHttpOutboundTransport,
  DidCommMediatorPickupStrategy,
  DidCommMessageForwardingStrategy,
  DidCommMessagePickupEventTypes,
  type DidCommMessagePickupLiveSessionSavedEvent,
  type DidCommMessageReceivedEvent,
  DidCommMessageSender,
  DidCommMimeType,
  DidCommModule,
  DidCommTransportService,
  type DidCommTransportSession,
  DidCommTrustPingMessage,
  DidCommWsOutboundTransport,
} from '@credo-ts/didcomm'
import { agentDependencies, DidCommHttpInboundTransport, DidCommWsInboundTransport } from '@credo-ts/node'
import { askar } from '@openwallet-foundation/askar-nodejs'
import { afterEach, describe, expect, test } from 'vitest'
import type { WebSocket } from 'ws'

import { MessageRepository } from '../storage/MessageRepository.js'
import { StorageServiceMessageQueue } from '../storage/StorageMessageQueue.js'
import { ClaimTrackingQueueTransportRepository } from './ClaimTrackingQueueTransportRepository.js'
import { livePushToLocalSession } from './livePushToLocalSession.js'
import { wireLiveSessionClaimRelease } from './liveSessionClaimRelease.js'
import { releaseClaimsOfFailedDelivery } from './releaseClaimsOfFailedDelivery.js'

// A real mediator and a real live-mode wallet over a real WebSocket, with the queue and claim TTL the mediator
// runs with (Credo storage, 30 s claims) and queue-and-live forwarding. One live push is lost and its socket then
// dies, as when a phone drops its connection: the mediator wrote the message to the socket, the wallet never got
// it. The wallet reconnects at once (Credo's default reconnect backoff), as the user's own wallet does.

const CLAIM_TTL_MS = 30_000

const freePort = () =>
  new Promise<number>((resolve, reject) => {
    const server = createServer()
    server.once('error', reject)
    server.listen(0, () => {
      const address = server.address()
      server.close(() =>
        address && typeof address === 'object' ? resolve(address.port) : reject(new Error('no port'))
      )
    })
  })

/** Swallows the next WebSocket send it is armed for, then closes that socket, like a push lost on a dying link. */
const lossyLink = { armed: false, lost: 0, closedAt: 0 }

@injectable()
class LossyTransportService extends DidCommTransportService {
  public override saveSession(session: DidCommTransportSession): void {
    const send = session.send.bind(session)
    session.send = async (agentContext: AgentContext, encryptedMessage: DidCommEncryptedMessage) => {
      if (lossyLink.armed && session.type === 'WebSocket') {
        lossyLink.armed = false
        lossyLink.lost++
        setTimeout(() => {
          lossyLink.closedAt = Date.now()
          ;(session as DidCommTransportSession & { socket: WebSocket }).socket.terminate()
        }, 50)
        return
      }
      return send(agentContext, encryptedMessage)
    }
    super.saveSession(session)
  }
}

// Registered as the last module, as the mediator registers its overrides, so every service shares one instance.
class LossyTransportModule implements Module {
  public register(dependencyManager: DependencyManager): void {
    dependencyManager.registerSingleton(DidCommTransportService, LossyTransportService)
  }
}

async function startPair({ releaseClaims, pushFirst = false }: { releaseClaims: boolean; pushFirst?: boolean }) {
  const { AskarModule } = await import('@credo-ts/askar')
  const askarModule = (id: string) =>
    new AskarModule({
      askar,
      store: { id, key: 'e2e-test-key', database: { type: 'sqlite', config: { inMemory: true } } },
    })

  const [httpPort, wsPort] = [await freePort(), await freePort()]
  const queue = new ClaimTrackingQueueTransportRepository(
    new StorageServiceMessageQueue({ claimTtlMs: CLAIM_TTL_MS }),
    CLAIM_TTL_MS
  )
  if (pushFirst) queue.enableLivePushFirst(livePushToLocalSession)

  const mediator = new Agent({
    config: {},
    dependencies: agentDependencies,
    modules: {
      askar: askarModule(`mediator-${utils.uuid()}`),
      didcomm: new DidCommModule({
        // HTTP first, as the wallet connects and provisions; it opens the WebSocket only for live pickup.
        endpoints: [`http://localhost:${httpPort}`, `ws://localhost:${wsPort}`],
        didCommMimeType: DidCommMimeType.V0,
        queueTransportRepository: queue,
        transports: {
          inbound: [
            new DidCommHttpInboundTransport({ port: httpPort }),
            new DidCommWsInboundTransport({ port: wsPort }),
          ],
          outbound: [new DidCommWsOutboundTransport(), new DidCommHttpOutboundTransport()],
        },
        connections: { autoAcceptConnections: true },
        mediator: {
          autoAcceptMediationRequests: true,
          messageForwardingStrategy: DidCommMessageForwardingStrategy.QueueAndLiveModeDelivery,
        },
        basicMessages: false,
        credentials: false,
        proofs: false,
      }),
      lossyTransport: new LossyTransportModule(),
    },
  })
  await mediator.initialize()

  if (releaseClaims) {
    releaseClaimsOfFailedDelivery(
      mediator.dependencyManager.resolve(DidCommMessageSender),
      queue,
      mediator.config.logger
    )
  }
  const stopRelease = releaseClaims
    ? wireLiveSessionClaimRelease({
        agentContext: mediator.context,
        events: mediator.events,
        messagePickup: mediator.didcomm.messagePickup,
        queue,
        logger: mediator.config.logger,
      })
    : () => {}

  const wallet = new Agent({
    config: {},
    dependencies: agentDependencies,
    modules: {
      askar: askarModule(`wallet-${utils.uuid()}`),
      didcomm: new DidCommModule({
        transports: { outbound: [new DidCommWsOutboundTransport(), new DidCommHttpOutboundTransport()] },
        connections: { autoAcceptConnections: true },
        mediationRecipient: { mediatorPickupStrategy: DidCommMediatorPickupStrategy.PickUpV2LiveMode },
        credentials: false,
        proofs: false,
      }),
    },
  })
  await wallet.initialize()

  const liveSessions: number[] = []
  let mediatorConnectionId = ''
  mediator.events.on<DidCommMessagePickupLiveSessionSavedEvent>(
    DidCommMessagePickupEventTypes.LiveSessionSaved,
    (event) => {
      liveSessions.push(Date.now())
      mediatorConnectionId = event.payload.session.connectionId
    }
  )

  const invitation = await mediator.didcomm.oob.createInvitation({ multiUseInvitation: true })
  const { connectionRecord } = await wallet.didcomm.oob.receiveInvitation(invitation.outOfBandInvitation, {
    label: 'wallet',
  })
  if (!connectionRecord) throw new Error('no connection to the mediator')
  const connection = await wallet.didcomm.connections.returnWhenIsConnected(connectionRecord.id)
  const mediation = await wallet.didcomm.mediationRecipient.provision(connection)
  await wallet.didcomm.mediationRecipient.setDefaultMediator(mediation)
  const routing = await wallet.didcomm.mediationRecipient.getRouting({ mediatorId: mediation.id })
  await wallet.didcomm.mediationRecipient.initiateMessagePickup(
    mediation,
    DidCommMediatorPickupStrategy.PickUpV2LiveMode
  )
  await expect.poll(() => liveSessions.length, { timeout: 10_000 }).toBeGreaterThan(0)

  // What the wallet received, by ciphertext, and when.
  const received = new Map<string, number>()
  wallet.events.on<DidCommMessageReceivedEvent>(DidCommEventTypes.DidCommMessageReceived, (event) => {
    const message = event.payload.message as Partial<DidCommEncryptedMessage>
    if (message.ciphertext) received.set(message.ciphertext, Date.now())
  })

  const envelopeService = wallet.dependencyManager.resolve(DidCommEnvelopeService)
  /** Posts to the mediator what an issuer sends: a message packed for the wallet, in a forward for the mediator. */
  const forwardToWallet = async () => {
    const message = await envelopeService.packMessage(wallet.context, new DidCommTrustPingMessage({}), {
      recipientKeys: [routing.recipientKey],
      routingKeys: [],
      senderKey: null,
    })
    const forward = new DidCommForwardMessage({
      to: TypedArrayEncoder.toBase58(routing.recipientKey.publicKey.publicKey),
      message,
    })
    const packed = await envelopeService.packMessage(wallet.context, forward, {
      recipientKeys: [routing.routingKeys[0]],
      routingKeys: [],
      senderKey: null,
    })
    const response = await fetch(`http://localhost:${httpPort}`, {
      method: 'POST',
      headers: { 'content-type': DidCommMimeType.V0 },
      body: JSON.stringify(packed),
    })
    expect(response.status).toBeLessThan(300)
    return message.ciphertext
  }

  const stop = async () => {
    stopRelease()
    await wallet.shutdown()
    await mediator.shutdown()
  }
  /** Messages still stored for the wallet, claimed or not. */
  const storedCount = async () =>
    (await mediator.context.resolve(MessageRepository).findByConnectionId(mediator.context, mediatorConnectionId))
      .length
  /**
   * Holds the mediator's next take from the queue until the wallet's session has closed and its claims were given
   * back: a pickup that started while the session was open and takes the message just after. Resolves with the number
   * of messages that take returned.
   */
  const holdNextTakeUntilRelease = () =>
    new Promise<number>((resolve) => {
      const take = queue.takeFromQueue.bind(queue)
      queue.takeFromQueue = async (agentContext, options) => {
        queue.takeFromQueue = take
        const records = () =>
          mediator.context.resolve(MessageRepository).findByConnectionId(mediator.context, mediatorConnectionId)
        await expect
          .poll(async () => (await records()).some((record) => !record.isClaimed(Date.now())), {
            timeout: 5_000,
            interval: 2,
          })
          .toBe(true)
        const messages = await take(agentContext, options)
        resolve(messages.length)
        return messages
      }
    })
  return { forwardToWallet, received, liveSessions, queue, storedCount, holdNextTakeUntilRelease, stop }
}

describe('push-first delivery to a live session', () => {
  let stop: (() => Promise<void>) | undefined
  afterEach(async () => {
    lossyLink.armed = false
    lossyLink.lost = 0
    lossyLink.closedAt = 0
    await stop?.()
    stop = undefined
  })

  test('delivers each message live, and its acknowledgement removes it from the queue', async () => {
    const pair = await startPair({ releaseClaims: true, pushFirst: true })
    stop = pair.stop

    const sent = [await pair.forwardToWallet(), await pair.forwardToWallet(), await pair.forwardToWallet()]
    await expect.poll(() => sent.every((ciphertext) => pair.received.has(ciphertext)), { timeout: 5_000 }).toBe(true)
    await expect.poll(() => pair.storedCount(), { timeout: 5_000 }).toBe(0)
    expect(pair.queue.trackedClaimCount).toBe(0)
  }, 30_000)

  test('recovers a push lost in a closing socket on the next live session', async () => {
    const pair = await startPair({ releaseClaims: true, pushFirst: true })
    stop = pair.stop

    const first = await pair.forwardToWallet()
    await expect.poll(() => pair.received.has(first), { timeout: 5_000 }).toBe(true)

    lossyLink.armed = true
    const lost = await pair.forwardToWallet()
    await expect.poll(() => lossyLink.lost, { timeout: 5_000 }).toBe(1)

    await expect.poll(() => pair.received.has(lost), { timeout: 5_000 }).toBe(true)
    expect((pair.received.get(lost) ?? 0) - lossyLink.closedAt).toBeLessThan(CLAIM_TTL_MS / 10)
    await expect.poll(() => pair.storedCount(), { timeout: 5_000 }).toBe(0)
    expect(pair.queue.trackedClaimCount).toBe(0)
  }, 30_000)

  // Without Redis, Credo itself picks up from the queue after each forward, also after a push-first one.
  test("recovers a message Credo's own pickup takes just after its session closed", async () => {
    const pair = await startPair({ releaseClaims: true, pushFirst: true })
    stop = pair.stop

    const first = await pair.forwardToWallet()
    await expect.poll(() => pair.received.has(first), { timeout: 5_000 }).toBe(true)

    lossyLink.armed = true
    const taken = pair.holdNextTakeUntilRelease()
    const lost = await pair.forwardToWallet()
    // The pickup took the released message, claiming it again, with no session left to send it on.
    await expect(taken).resolves.toBe(1)

    await expect.poll(() => pair.received.has(lost), { timeout: 5_000 }).toBe(true)
    expect((pair.received.get(lost) ?? 0) - lossyLink.closedAt).toBeLessThan(CLAIM_TTL_MS / 10)
    await expect.poll(() => pair.storedCount(), { timeout: 5_000 }).toBe(0)
  }, 30_000)
})

describe('a live push lost in a closing socket', () => {
  let stop: (() => Promise<void>) | undefined
  afterEach(async () => {
    lossyLink.armed = false
    lossyLink.lost = 0
    lossyLink.closedAt = 0
    await stop?.()
    stop = undefined
  })

  test('is delivered on the live session that opens next, well inside the claim TTL', async () => {
    const pair = await startPair({ releaseClaims: true })
    stop = pair.stop

    // A push that is not lost arrives live.
    const first = await pair.forwardToWallet()
    await expect.poll(() => pair.received.has(first), { timeout: 5_000 }).toBe(true)

    lossyLink.armed = true
    const lost = await pair.forwardToWallet()
    await expect.poll(() => lossyLink.lost, { timeout: 5_000 }).toBe(1)

    // Either the wallet's reconnect pickup finds it (the release finished first) or it is pushed on the new live
    // session (the pickup ran first): both well inside the claim TTL.
    await expect.poll(() => pair.received.has(lost), { timeout: 5_000 }).toBe(true)
    const recoveredInMs = (pair.received.get(lost) ?? 0) - lossyLink.closedAt
    expect(recoveredInMs).toBeLessThan(CLAIM_TTL_MS / 10)

    // Acknowledged on the new session, so nothing is left claimed in memory.
    await expect.poll(() => pair.queue.trackedClaimCount, { timeout: 5_000 }).toBe(0)
  }, 30_000)

  test('without the release, the reconnect finds nothing and the message waits behind its claim', async () => {
    const pair = await startPair({ releaseClaims: false })
    stop = pair.stop

    const first = await pair.forwardToWallet()
    await expect.poll(() => pair.received.has(first), { timeout: 5_000 }).toBe(true)

    lossyLink.armed = true
    const lost = await pair.forwardToWallet()
    await expect.poll(() => lossyLink.lost, { timeout: 5_000 }).toBe(1)
    const sessionsBefore = pair.liveSessions.length

    // The wallet is back in live mode, yet the message stays undelivered while its claim holds.
    await expect.poll(() => pair.liveSessions.length, { timeout: 5_000 }).toBeGreaterThan(sessionsBefore)
    await new Promise((resolve) => setTimeout(resolve, 5_000))
    expect(pair.received.has(lost)).toBe(false)
  }, 30_000)
})
