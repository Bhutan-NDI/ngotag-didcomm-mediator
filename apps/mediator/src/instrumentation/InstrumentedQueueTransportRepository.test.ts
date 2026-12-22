import type { AgentContext } from '@credo-ts/core'
import type { AddMessageOptions } from '@credo-ts/didcomm'
import { context, propagation, trace } from '@opentelemetry/api'
import { node } from '@opentelemetry/sdk-node'
import { afterAll, beforeAll, describe, expect, test, vi } from 'vitest'

import { ClaimTrackingQueueTransportRepository } from '../message-delivery/ClaimTrackingQueueTransportRepository.js'
import type { TelemetryCarrier } from '../telemetry/api.js'
import { InstrumentedQueueTransportRepository } from './InstrumentedQueueTransportRepository.js'

const provider = new node.NodeTracerProvider()

beforeAll(() => {
  provider.register()
})

afterAll(async () => {
  await provider.shutdown()
  propagation.disable()
  context.disable()
  trace.disable()
})

describe('InstrumentedQueueTransportRepository', () => {
  test('a push-first delivery runs inside the enqueue span whose context is stored with the message', async () => {
    const stored: Array<TelemetryCarrier | undefined> = []
    const tracking = new ClaimTrackingQueueTransportRepository(
      {
        getAvailableMessageCount: async () => 0,
        takeFromQueue: async () => [],
        removeMessages: async () => {},
        releaseClaims: async () => 0,
        createMessageId: () => 'm1',
        addMessage: async (_context: AgentContext, options: AddMessageOptions & { telemetry?: TelemetryCarrier }) => {
          stored.push(options.telemetry)
          return 'm1'
        },
      },
      30_000
    )
    const push = vi.fn(async () => {
      await Promise.resolve()
      return trace.getActiveSpan()?.spanContext()
    })
    tracking.enableLivePushFirst(() => push as unknown as () => Promise<void>)

    await new InstrumentedQueueTransportRepository(tracking, 'dynamodb').addMessage({} as AgentContext, {
      connectionId: 'live',
      recipientDids: [],
      payload: { protected: '', iv: 'iv', ciphertext: '', tag: '' },
    })

    const spanOfPush = await push.mock.results[0].value
    expect(spanOfPush).toBeDefined()
    expect(stored[0]?.traceparent).toBe(`00-${spanOfPush.traceId}-${spanOfPush.spanId}-01`)
  })
})
