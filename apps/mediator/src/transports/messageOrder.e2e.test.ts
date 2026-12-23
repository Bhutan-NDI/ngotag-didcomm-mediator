import { createServer } from 'node:net'
import { Agent, type AgentContext, TypedArrayEncoder, utils } from '@credo-ts/core'
import {
  type AddMessageOptions,
  DidCommBasicMessage,
  DidCommEnvelopeService,
  DidCommForwardMessage,
  DidCommHttpOutboundTransport,
  DidCommMediationRepository,
  DidCommMessageForwardingStrategy,
  DidCommMimeType,
  DidCommModule,
  type DidCommRouting,
  InMemoryQueueTransportRepository,
} from '@credo-ts/didcomm'
import { agentDependencies, DidCommHttpInboundTransport } from '@credo-ts/node'
import { askar } from '@openwallet-foundation/askar-nodejs'
import { afterAll, beforeAll, describe, expect, test } from 'vitest'

// Two real agents, a mediator and a wallet it mediates for, over real HTTP.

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

describe('messages handled side by side, end to end', () => {
  const queue = new InMemoryQueueTransportRepository()
  /** Holds back the writes to the queue: of one message, or of all. */
  let held: { ciphertext?: string; until: Promise<void> } | undefined
  let heldWrites = 0
  let mediator: Agent
  let wallet: Agent
  let endpoint: string
  let mediatedConnectionId: string
  let newRouting: () => Promise<DidCommRouting>

  beforeAll(async () => {
    process.env = { ...process.env, LOG_LEVEL: 'off', ASKAR__STORE_ID: 'test', ASKAR__STORE_KEY: 'test' }
    // Loaded here, after the native binding above: Credo's Askar module reads the binding once, when it is first imported.
    const { AskarModule } = await import('@credo-ts/askar')
    const { InstrumentationOverridesModule } = await import('../instrumentation/InstrumentationOverridesModule.js')
    const askarModule = (id: string) =>
      new AskarModule({
        askar,
        store: { id, key: 'e2e-test-key', database: { type: 'sqlite', config: { inMemory: true } } },
      })

    const holdingQueue = Object.assign(Object.create(queue) as InMemoryQueueTransportRepository, {
      async addMessage(agentContext: AgentContext, options: AddMessageOptions) {
        if (held && (held.ciphertext ?? options.payload.ciphertext) === options.payload.ciphertext) {
          heldWrites++
          await held.until
        }
        return queue.addMessage(agentContext, options)
      },
    })

    const port = await freePort()
    endpoint = `http://localhost:${port}`
    mediator = new Agent({
      config: {},
      dependencies: agentDependencies,
      modules: {
        askar: askarModule(`mediator-${utils.uuid()}`),
        didcomm: new DidCommModule({
          endpoints: [endpoint],
          didCommMimeType: DidCommMimeType.V0,
          processDidCommMessagesConcurrently: true,
          queueTransportRepository: holdingQueue,
          transports: {
            inbound: [new DidCommHttpInboundTransport({ port })],
            outbound: [new DidCommHttpOutboundTransport()],
          },
          connections: { autoAcceptConnections: true },
          mediator: {
            autoAcceptMediationRequests: true,
            messageForwardingStrategy: DidCommMessageForwardingStrategy.QueueOnly,
          },
          basicMessages: false,
          credentials: false,
          proofs: false,
        }),
        instrumentationOverrides: new InstrumentationOverridesModule(),
      },
    })
    await mediator.initialize()

    wallet = new Agent({
      config: {},
      dependencies: agentDependencies,
      modules: {
        askar: askarModule(`wallet-${utils.uuid()}`),
        didcomm: new DidCommModule({
          transports: { outbound: [new DidCommHttpOutboundTransport()] },
          connections: { autoAcceptConnections: true },
          credentials: false,
          proofs: false,
        }),
      },
    })
    await wallet.initialize()

    const invitation = await mediator.didcomm.oob.createInvitation({ multiUseInvitation: true })
    const { connectionRecord } = await wallet.didcomm.oob.receiveInvitation(invitation.outOfBandInvitation, {
      label: 'wallet',
    })
    if (!connectionRecord) throw new Error('no connection to the mediator')
    // Mediation is requested as soon as the wallet's side is done, while the mediator may still be storing its own.
    const connection = await wallet.didcomm.connections.returnWhenIsConnected(connectionRecord.id)
    const mediation = await wallet.didcomm.mediationRecipient.provision(connection)
    newRouting = () => wallet.didcomm.mediationRecipient.getRouting({ mediatorId: mediation.id })

    const [mediatedConnection] = await mediator.didcomm.connections.findAllByOutOfBandId(invitation.id)
    mediatedConnectionId = mediatedConnection.id
  }, 60_000)

  afterAll(async () => {
    await wallet?.shutdown()
    await mediator?.shutdown()
  })

  const forward = async (routing: DidCommRouting, content: string) => {
    const envelopeService = wallet.dependencyManager.resolve(DidCommEnvelopeService)
    const message = await envelopeService.packMessage(wallet.context, new DidCommBasicMessage({ content }), {
      recipientKeys: [routing.recipientKey],
      routingKeys: [],
      senderKey: null,
    })
    const packed = await envelopeService.packMessage(
      wallet.context,
      new DidCommForwardMessage({
        to: TypedArrayEncoder.toBase58(routing.recipientKey.publicKey.publicKey),
        message,
      }),
      { recipientKeys: [routing.routingKeys[0]], routingKeys: [], senderKey: null }
    )
    return { message, body: JSON.stringify(packed) }
  }
  const post = (body: string) =>
    fetch(endpoint, { method: 'POST', headers: { 'content-type': DidCommMimeType.V0 }, body })
  const queued = () => queue.getAvailableMessageCount(mediator.context, { connectionId: mediatedConnectionId })

  test('keys one wallet registers at the same moment are all kept', async () => {
    const routings = await Promise.all(Array.from({ length: 20 }, newRouting))
    const added = routings.map((routing) => TypedArrayEncoder.toBase58(routing.recipientKey.publicKey.publicKey))

    const mediation = await mediator.dependencyManager
      .resolve(DidCommMediationRepository)
      .getByConnectionId(mediator.context, mediatedConnectionId)
    expect(mediation.recipientKeys).toEqual(expect.arrayContaining(added))
  })

  test('a forward that takes long does not hold up another one', async () => {
    const routing = await newRouting()
    const slow = await forward(routing, 'slow')
    const quick = await forward(routing, 'quick')
    let release = () => {}
    const until = new Promise<void>((resolve) => {
      release = resolve
    })
    held = { ciphertext: slow.message.ciphertext, until }
    const before = await queued()

    try {
      expect((await post(slow.body)).status).toBe(200)
      expect((await post(quick.body)).status).toBe(200)
      await expect.poll(queued).toBe(before + 1)
    } finally {
      release()
    }
    await expect.poll(queued).toBe(before + 2)
  })

  test('a burst waits for its turn: at most 50 messages are handled at once, and all are stored', async () => {
    const routing = await newRouting()
    const forwards = await Promise.all(Array.from({ length: 100 }, (_, i) => forward(routing, `burst ${i}`)))
    const before = await queued()
    let release = () => {}
    const until = new Promise<void>((resolve) => {
      release = resolve
    })
    held = { until }
    heldWrites = 0

    const responses = Promise.all(forwards.map(({ body }) => post(body)))
    try {
      await expect.poll(() => heldWrites).toBe(50)
      // Time enough for more to come through, if anything let them.
      await new Promise((resolve) => setTimeout(resolve, 300))
      expect(heldWrites).toBe(50)
    } finally {
      release()
    }
    expect((await responses).every((response) => response.status === 200)).toBe(true)
    await expect.poll(queued).toBe(before + 100)
  })
})
