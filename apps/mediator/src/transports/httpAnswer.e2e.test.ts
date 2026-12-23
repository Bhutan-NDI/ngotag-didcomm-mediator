import { createServer } from 'node:net'
import { Agent, DidKey, Kms, utils } from '@credo-ts/core'
import {
  DidCommEnvelopeService,
  DidCommForwardMessage,
  DidCommMessageHandlerRegistry,
  DidCommMimeType,
  DidCommModule,
} from '@credo-ts/didcomm'
import { agentDependencies } from '@credo-ts/node'
import { askar } from '@openwallet-foundation/askar-nodejs'
import { afterAll, beforeAll, describe, expect, test } from 'vitest'

// A real agent with the mediator's own receiver and HTTP transport, over real HTTP. A middleware stands in for the
// handling, so that a test decides how long it takes.

const TIME_LIMIT_MS = 1_000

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

describe('what an HTTP sender is answered, end to end', () => {
  let mediator: Agent
  let endpoint: string
  let packed: () => Promise<string>
  let handled = 0
  let until: Promise<void> | undefined

  beforeAll(async () => {
    process.env = { ...process.env, LOG_LEVEL: 'off', ASKAR__STORE_ID: 'test', ASKAR__STORE_KEY: 'test' }
    // Loaded here, after the native binding above: Credo's Askar module reads the binding once, when it is first imported.
    const { AskarModule } = await import('@credo-ts/askar')
    const { InstrumentationOverridesModule } = await import('../instrumentation/InstrumentationOverridesModule.js')
    const { AdmissionHttpInboundTransport } = await import('./AdmissionHttpInboundTransport.js')

    const port = await freePort()
    endpoint = `http://localhost:${port}`
    mediator = new Agent({
      config: {},
      dependencies: agentDependencies,
      modules: {
        askar: new AskarModule({
          askar,
          store: {
            id: `mediator-${utils.uuid()}`,
            key: 'e2e-test-key',
            database: { type: 'sqlite', config: { inMemory: true } },
          },
        }),
        didcomm: new DidCommModule({
          endpoints: [endpoint],
          didCommMimeType: DidCommMimeType.V0,
          processDidCommMessagesConcurrently: true,
          transports: {
            inbound: [new AdmissionHttpInboundTransport({ port, processedMessageListenerTimeoutMs: TIME_LIMIT_MS })],
          },
          basicMessages: false,
          credentials: false,
          proofs: false,
        }),
        instrumentationOverrides: new InstrumentationOverridesModule(),
      },
    })
    mediator.dependencyManager.resolve(DidCommMessageHandlerRegistry).messageHandlerMiddlewares.unshift(async () => {
      await until
      handled++
    })
    await mediator.initialize()

    const { outOfBandInvitation } = await mediator.didcomm.oob.createInvitation({ multiUseInvitation: true })
    const [service] = outOfBandInvitation.getInlineServices()
    const { publicJwk } = DidKey.fromDid(service.recipientKeys[0])
    if (!publicJwk.is(Kms.Ed25519PublicJwk)) throw new Error('unexpected key type')
    const envelopeService = mediator.dependencyManager.resolve(DidCommEnvelopeService)
    packed = async () =>
      JSON.stringify(
        await envelopeService.packMessage(
          mediator.context,
          new DidCommForwardMessage({ to: 'anybody', message: { protected: '', iv: '', ciphertext: '', tag: '' } }),
          { recipientKeys: [publicJwk], routingKeys: [], senderKey: null }
        )
      )
  }, 60_000)

  afterAll(async () => {
    await mediator?.shutdown()
  })

  const post = async (body: string) => {
    const start = performance.now()
    const response = await fetch(endpoint, { method: 'POST', headers: { 'content-type': DidCommMimeType.V0 }, body })
    return { status: response.status, body: await response.text(), ms: performance.now() - start }
  }

  test('202 for a message that still waits for its turn at the time limit, and it is handled later', async () => {
    let release = () => {}
    until = new Promise<void>((resolve) => {
      release = resolve
    })
    try {
      // These take every place there is. They are acknowledged as soon as their handling starts.
      const first = await Promise.all(Array.from({ length: 50 }, async () => post(await packed())))
      expect(first.every(({ status }) => status === 200)).toBe(true)

      const waiting = await post(await packed())
      expect(waiting).toMatchObject({ status: 202, body: '' })
      expect(waiting.ms).toBeGreaterThanOrEqual(TIME_LIMIT_MS - 50)
      expect(handled).toBe(0)
    } finally {
      release()
    }
    await expect.poll(() => handled).toBe(51)
  })

  test.each([
    ['cannot be decrypted', async () => JSON.stringify({ ...JSON.parse(await packed()), ciphertext: 'AAAA' })],
    ['is not a DIDComm message', async () => '{}'],
    ['is not a JSON object', async () => '1'],
    ['is not JSON', async () => 'no'],
  ])('500 at once for a message that %s', async (_, body) => {
    const answer = await post(await body())
    expect(answer).toMatchObject({ status: 500, body: 'Error processing message' })
    expect(answer.ms).toBeLessThan(TIME_LIMIT_MS / 2)
  })
})
