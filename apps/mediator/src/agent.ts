import type { Socket } from 'node:net'
import { AskarModule, AskarStoreDuplicateError } from '@credo-ts/askar'
import { Agent } from '@credo-ts/core'
import {
  DidCommMessageForwardingStrategy,
  DidCommMessageHandlerRegistry,
  DidCommMessageSender,
  DidCommMimeType,
  DidCommModule,
  DidCommOutOfBandRole,
  DidCommOutOfBandState,
} from '@credo-ts/didcomm'
import { DidCommPushNotificationsFcmModule } from '@credo-ts/didcomm-push-notifications'
import { agentDependencies, DidCommWsInboundTransport } from '@credo-ts/node'
import express, { type Express } from 'express'
import Redis from 'ioredis'
import type { WebSocket } from 'ws'
import { WebSocketServer } from 'ws'
import { loadAskar } from './config/askarLoader.js'
import { loadCacheStorage } from './config/cacheLoader.js'
import { ExtendedQueueTransportRepository, loadMessagePickupStorage } from './config/messagePickupLoader.js'
import { loadPushNotificationSender } from './config/pushNotificationLoader.js'
import { loadRedisMessageDelivery } from './config/redisMessageDeliveryLoader.js'
import { loadStorage } from './config/storageLoader.js'
import {
  config,
  configuredMessageForwardingStrategy,
  effectiveCredoMessageForwardingStrategy,
  logger,
} from './config.js'
import { cacheX25519Conversion } from './crypto/cacheX25519Conversion.js'
import { wireEventInstrumentation } from './instrumentation/eventInstrumentation.js'
import { InstrumentationOverridesModule } from './instrumentation/InstrumentationOverridesModule.js'
import { InstrumentedQueueTransportRepository } from './instrumentation/InstrumentedQueueTransportRepository.js'
import { instrumentQueuedDelivery } from './instrumentation/instrumentQueuedDelivery.js'
import {
  registerDbPoolAccessor,
  registerQueueAccessor,
  wsSessionClosed,
  wsSessionOpened,
} from './instrumentation/metrics.js'
import { ClaimTrackingQueueTransportRepository } from './message-delivery/ClaimTrackingQueueTransportRepository.js'
import { livePushToLocalSession } from './message-delivery/livePushToLocalSession.js'
import { wireLiveSessionClaimRelease } from './message-delivery/liveSessionClaimRelease.js'
import { releaseClaimsOfFailedDelivery } from './message-delivery/releaseClaimsOfFailedDelivery.js'
import { StorageServiceMessageQueue } from './storage/StorageMessageQueue.js'
import { registerWebSocketTelemetryContext } from './telemetry/api.js'
import { AdmissionHttpInboundTransport } from './transports/AdmissionHttpInboundTransport.js'
import { closeWebSocketClients } from './transports/closeWebSocketClients.js'
import { InstrumentedHttpOutboundTransport } from './transports/InstrumentedHttpOutboundTransport.js'
import { InstrumentedWsOutboundTransport } from './transports/InstrumentedWsOutboundTransport.js'
import { createQueueAdmissionMiddleware } from './transports/queueAdmissionMiddleware.js'
import { startWsHeartbeat } from './transports/wsHeartbeat.js'

async function createModules({
  queueTransportRepository,
  app,
  socketServer,
}: {
  queueTransportRepository: ExtendedQueueTransportRepository
  app: Express
  socketServer: WebSocketServer
}) {
  const modules = {
    didcomm: new DidCommModule({
      endpoints: config.agentEndpoints,
      useDidSovPrefixWhereAllowed: true,
      // Credo's default is one message at a time for the whole mediator. The messages of one connection still
      // keep their order, see InstrumentedMessageReceiver.
      processDidCommMessagesConcurrently: true,
      didCommMimeType: DidCommMimeType.V0,
      queueTransportRepository,

      transports: {
        inbound: [
          new AdmissionHttpInboundTransport({ app, port: config.agentPort }),
          new DidCommWsInboundTransport({ server: socketServer }),
        ],
        outbound: [new InstrumentedHttpOutboundTransport(), new InstrumentedWsOutboundTransport()],
      },

      connections: {
        autoAcceptConnections: true,
      },
      mediator: {
        autoAcceptMediationRequests: true,
        // With Redis multi-instance delivery, the Redis queue listener is the
        // single owner of live delivery and fallback. Configuring Credo to
        // queue only avoids a second, concurrent queue drain while preserving
        // the application's QueueAndLiveModeDelivery behaviour.
        messageForwardingStrategy: effectiveCredoMessageForwardingStrategy,
      },

      // Protocols not needed for mediator
      basicMessages: false,
      credentials: false,
      proofs: false,
    }),
    pushNotificationsFcm: new DidCommPushNotificationsFcmModule(),
  } as const

  return modules
}

function instrumentSocketServer(socketServer: WebSocketServer): void {
  socketServer.on('connection', (socket: WebSocket, request) => {
    registerWebSocketTelemetryContext(socket, request.headers)
    wsSessionOpened()
    socket.on('close', () => {
      wsSessionClosed()
    })
  })
}

interface RuntimeHandles {
  abortController: AbortController
  closeWebSocketClients: () => Promise<void>
  stopCache: () => Promise<void>
  stopHeartbeat: () => void
  stopQueue: () => Promise<void>
  stopRedisDelivery: () => Promise<void>
  stopClaimRelease: () => void
}

const runtimeHandles = new WeakMap<Agent, RuntimeHandles>()

export async function createAgent() {
  // Credo recomputes the Ed25519 -> X25519 key conversion on every pack and unpack; remember it (see the module).
  cacheX25519Conversion()

  // We create our own instance of express here. This is not required
  // but allows use to use the same server (and port) for both WebSockets and HTTP
  const app = express()
  const socketServer = new WebSocketServer({ noServer: true })
  const redisClient = config.cache.type === 'redis' ? new Redis.default(config.cache.redisUrl) : undefined
  const abortController = new AbortController()

  if (configuredMessageForwardingStrategy !== effectiveCredoMessageForwardingStrategy) {
    logger.warn('Redis multi-instance delivery is taking ownership of live queued-message delivery.', {
      configuredMessageForwardingStrategy,
      effectiveCredoMessageForwardingStrategy,
    })
  }

  instrumentSocketServer(socketServer)

  // Flow fix (independent of instrumentation): keep idle live-mode WebSocket
  // connections alive so an intermediary idle timeout doesn't silently drop them
  // and tear down the live pickup session. Set WS_HEARTBEAT_INTERVAL_SECONDS=0 to
  // disable for fully-stock WS behaviour.
  const stopHeartbeat = startWsHeartbeat(socketServer, config.wsHeartbeatIntervalSeconds * 1000)

  // Wrap whichever pickup-queue backend is configured (credo | postgres | dynamodb)
  // so queue operations have the same telemetry regardless of backend.
  const baseQueueTransportRepository = await loadMessagePickupStorage({ redisClient })
  // Remembers the claims of unacknowledged deliveries, so a closed live session can give them back early.
  const claimTrackingQueue = new ClaimTrackingQueueTransportRepository(
    baseQueueTransportRepository,
    config.messagePickup.claimTtlMs
  )
  const queueTransportRepository = new InstrumentedQueueTransportRepository(
    claimTrackingQueue,
    config.messagePickup.storage.type
  )
  const storageModules = loadStorage()
  const askarModules = await loadAskar()
  const cacheModules = loadCacheStorage({
    redisClient,
  })

  const modules = {
    ...storageModules,
    ...askarModules,
    ...cacheModules,
    ...(await createModules({
      queueTransportRepository,
      app,
      socketServer,
    })),
    instrumentationOverrides: new InstrumentationOverridesModule(),
  } as const

  const agent = new Agent<typeof modules & { askar: AskarModule }>({
    config: {
      logger,
      autoUpdateStorageOnStartup: true,
    },
    dependencies: agentDependencies,
    modules: modules as typeof modules & { askar: AskarModule },
  })

  // A forward the queue cannot store is refused before it is acknowledged or handled. First in the list: the
  // HTTP session waits for this middleware's answer (see AdmissionHttpInboundTransport).
  agent.dependencyManager.resolve(DidCommMessageHandlerRegistry).messageHandlerMiddlewares.unshift(
    createQueueAdmissionMiddleware({
      queueTransportRepository,
      messageForwardingStrategy: effectiveCredoMessageForwardingStrategy,
      logger,
    })
  )

  // Added health check endpoint
  app.get('/health', async (_req, res) => {
    res.sendStatus(202)
  })

  app.get('/invite', async (req, res) => {
    if (!req.query._oobid || typeof req.query._oobid !== 'string') {
      return res.status(400).send('Missing or invalid _oobid')
    }

    const outOfBandRecord = await agent.didcomm.oob.findById(req.query._oobid)

    if (
      !outOfBandRecord ||
      outOfBandRecord.role !== DidCommOutOfBandRole.Sender ||
      outOfBandRecord.state !== DidCommOutOfBandState.AwaitResponse
    ) {
      return res.status(400).send(`No invitation found for _oobid ${req.query._oobid}`)
    }

    return res.send(outOfBandRecord.outOfBandInvitation.toJSON())
  })

  try {
    await agent.modules.askar.provisionStore()
    agent.config.logger.info('Provisioned store')
  } catch (error) {
    if (error instanceof AskarStoreDuplicateError) {
      agent.config.logger.info('Store already exists')
    } else {
      agent.config.logger.error('Error provisioning store', {
        error,
      })
    }
  }

  // Optionally initialize queue transport repository
  // TODO: We should refactor this so it's handled by the agent.initialize (using a module?)
  await queueTransportRepository.initialize?.(agent)

  await agent.initialize()

  const inboundTransport = agent.didcomm.config.inboundTransports.find(
    (transport) => transport instanceof AdmissionHttpInboundTransport
  )

  inboundTransport?.server?.on('listening', () => {
    logger.info(`Agent listening on port ${config.agentPort}`)
  })

  inboundTransport?.server?.on('error', (err) => {
    logger.error(`Agent failed to start on port ${config.agentPort}`, err)
  })

  inboundTransport?.server?.on('close', () => {
    logger.info(`Agent stopped listening on port ${config.agentPort}`)
  })

  // When an 'upgrade' to WS is made on our http server, we forward the
  // request to the WS server
  inboundTransport?.server?.on('upgrade', (request, socket, head) => {
    // Refuse new live sessions once shutdown has started, so the WS server can drain.
    if (abortController.signal.aborted) {
      socket.destroy()
      return
    }
    socketServer.handleUpgrade(request, socket as Socket, head, (socket) => {
      socketServer.emit('connection', socket, request)
    })
  })

  if (baseQueueTransportRepository instanceof StorageServiceMessageQueue) {
    registerQueueAccessor(() => baseQueueTransportRepository.getQueueStats(agent.context))
  }
  if (
    'getPoolStats' in baseQueueTransportRepository &&
    typeof baseQueueTransportRepository.getPoolStats === 'function'
  ) {
    const getPoolStats = baseQueueTransportRepository.getPoolStats.bind(baseQueueTransportRepository)
    registerDbPoolAccessor('pickup', getPoolStats)
  }
  wireEventInstrumentation(agent)
  const messageSender = agent.dependencyManager.resolve(DidCommMessageSender)
  instrumentQueuedDelivery(messageSender)
  releaseClaimsOfFailedDelivery(messageSender, claimTrackingQueue, logger)

  await loadPushNotificationSender(agent)
  const stopRedisDelivery = await loadRedisMessageDelivery({
    agent,
    abortSignal: abortController.signal,
    // FIXME: somehow reusing the same Redis client makes everything fail
    /* redisClient */
  })
  // In queue-and-live mode, push a message for a wallet with a live session here while it is written, not after
  // (see addMessage). Queue-only keeps every message queued; direct delivery does not queue.
  if (configuredMessageForwardingStrategy === DidCommMessageForwardingStrategy.QueueAndLiveModeDelivery) {
    claimTrackingQueue.enableLivePushFirst(livePushToLocalSession)
  }
  const stopClaimRelease = wireLiveSessionClaimRelease({
    agentContext: agent.context,
    events: agent.events,
    messagePickup: agent.didcomm.messagePickup,
    queue: claimTrackingQueue,
    logger,
  })

  runtimeHandles.set(agent, {
    abortController,
    closeWebSocketClients: () => closeWebSocketClients(socketServer),
    stopCache: async () => {
      if (redisClient && redisClient.status !== 'end') await redisClient.quit()
    },
    stopHeartbeat,
    stopQueue: () => queueTransportRepository.shutdown(agent.context),
    stopRedisDelivery,
    stopClaimRelease,
  })

  return agent
}

export async function shutdownAgent(agent: Agent): Promise<void> {
  const handles = runtimeHandles.get(agent)
  runtimeHandles.delete(agent)
  handles?.abortController.abort()
  handles?.stopHeartbeat()

  // Stop inbound traffic before closing the clients its handlers use. Every step
  // runs even if an earlier one fails, so resources and telemetry are still released.
  const steps = [
    () => handles?.closeWebSocketClients(),
    () => handles?.stopClaimRelease(),
    () => agent.shutdown(),
    () => handles?.stopRedisDelivery(),
    () => handles?.stopQueue(),
    () => handles?.stopCache(),
  ]
  const errors: unknown[] = []
  for (const step of steps) {
    try {
      await step()
    } catch (error) {
      errors.push(error)
    }
  }
  if (errors.length === 0) return
  for (const error of errors.slice(1)) agent.config.logger.error('Additional mediator shutdown failure', { error })
  throw errors[0]
}

export type MediatorAgent = Agent<Awaited<ReturnType<typeof createModules>>>
