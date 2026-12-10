import { afterEach, beforeEach, describe, expect, it, mock } from 'bun:test';
import {
  InvalidSendManyConcurrencyError,
  SomeSendError,
  TransportSendError,
} from '../errors/index.js';
import type { MatadorSchema } from '../schema/index.js';
import { TopologyBuilder } from '../topology/builder.js';
import { LocalTransport, MultiTransport } from '../transport/index.js';
import type { MessageHandler, Transport } from '../transport/index.js';
import {
  MatadorEvent,
  createDummyEnvelope,
  createSubscriber,
} from '../types/index.js';
import { Matador } from './matador.js';

class UserCreatedEvent extends MatadorEvent {
  static readonly key = 'user.created';
  static readonly description = 'Fired when a new user is created';

  constructor(public data: { userId: string; email: string }) {
    super();
  }
}

class OrderPlacedEvent extends MatadorEvent {
  static readonly key = 'order.placed';
  static readonly description = 'Fired when an order is placed';

  constructor(public data: { orderId: string; amount: number }) {
    super();
  }
}

class StepOneEvent extends MatadorEvent {
  static readonly key = 'step.one';
  static readonly description = 'First step of a chain';

  constructor(public data: { id: string }) {
    super();
  }
}

class StepTwoEvent extends MatadorEvent {
  static readonly key = 'step.two';
  static readonly description =
    'Follow-up step dispatched from within step one';

  constructor(public data: { id: string }) {
    super();
  }
}

describe('Matador', () => {
  let transport: LocalTransport;
  let matador: Matador;

  beforeEach(() => {
    transport = new LocalTransport();
  });

  afterEach(async () => {
    if (matador) {
      await matador.shutdown();
    }
  });

  describe('configuration', () => {
    it('should create with schema in config using constructor', () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      expect(matador).toBeInstanceOf(Matador);
      expect(matador.isConnected()).toBe(false);
    });

    it('should support hooks as second argument for dependency injection', () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });
      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      const logs: string[] = [];
      const mockLogger = {
        debug: (msg: string) => logs.push(`debug: ${msg}`),
        info: (msg: string) => logs.push(`info: ${msg}`),
        warn: (msg: string) => logs.push(`warn: ${msg}`),
        error: (msg: string) => logs.push(`error: ${msg}`),
      };

      matador = new Matador(
        { transport, topology, schema },
        { logger: mockLogger },
      );

      expect(matador).toBeInstanceOf(Matador);
    });
  });

  describe('registration', () => {
    it('should register events via schema in constructor', () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'send-welcome-email',
        description: 'Sends welcome email',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      expect(matador).toBeInstanceOf(Matador);
    });

    it('should support multiple events in schema', () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const userSub = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });
      const orderSub = createSubscriber({
        name: 'handle-order',
        description: 'Handles order events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [userSub]],
        [OrderPlacedEvent.key]: [OrderPlacedEvent, [orderSub]],
      };

      matador = new Matador({ transport, topology, schema });

      expect(matador).toBeInstanceOf(Matador);
    });
  });

  describe('start', () => {
    it('should connect transport and be ready', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      expect(matador.isConnected()).toBe(true);
    });

    it('should throw if started twice', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      // start() is idempotent - calling it again should not throw
      await expect(matador.start()).resolves.toBeUndefined();
    });

    it('should throw on invalid schema', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      // Register duplicate subscriber names
      const sub1 = createSubscriber({
        name: 'same-name',
        description: 'Test subscriber',
        callback: async () => {},
      });
      const sub2 = createSubscriber({
        name: 'same-name',
        description: 'Test subscriber',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [sub1, sub2]],
      };

      matador = new Matador({ transport, topology, schema });

      expect(matador.start()).rejects.toThrow('Schema validation failed');
    });
  });

  describe('sendMany', () => {
    it('keeps a bounded number of events in flight and refills the window', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();
      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });
      const pending: Array<() => void> = [];
      transport.send = mock(
        () =>
          new Promise<string>((resolve) => {
            pending.push(() => resolve(transport.name));
          }),
      );
      matador = new Matador({
        transport,
        topology,
        schema: { [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]] },
      });
      await matador.start();

      const events = Array.from(
        { length: 33 },
        (_, userId) =>
          new UserCreatedEvent({
            userId: String(userId),
            email: 'test@example.com',
          }),
      );
      const results = matador.sendMany(events);
      await Bun.sleep(0);
      expect(transport.send).toHaveBeenCalledTimes(32);

      pending.shift()?.();
      await Bun.sleep(0);
      expect(transport.send).toHaveBeenCalledTimes(33);
      for (const confirm of pending) confirm();

      expect(
        (await results).every(
          (result) =>
            result.status === 'fulfilled' && result.value.subscribersSent === 1,
        ),
      ).toBe(true);
      await expect(matador.sendMany([])).resolves.toEqual([]);
    });

    it('uses the concurrency option as the in-flight window', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();
      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });
      const pending: Array<() => void> = [];
      transport.send = mock(
        () =>
          new Promise<string>((resolve) => {
            pending.push(() => resolve(transport.name));
          }),
      );
      matador = new Matador({
        transport,
        topology,
        schema: { [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]] },
      });
      await matador.start();

      const events = Array.from(
        { length: 5 },
        (_, userId) =>
          new UserCreatedEvent({
            userId: String(userId),
            email: 'test@example.com',
          }),
      );
      const results = matador.sendMany(events, { concurrency: 2 });
      await Bun.sleep(0);
      expect(transport.send).toHaveBeenCalledTimes(2);

      pending.shift()?.();
      await Bun.sleep(0);
      expect(transport.send).toHaveBeenCalledTimes(3);

      while (pending.length > 0) {
        pending.shift()?.();
        await Bun.sleep(0);
      }
      const settled = await results;
      expect(transport.send).toHaveBeenCalledTimes(5);
      expect(settled.every((result) => result.status === 'fulfilled')).toBe(
        true,
      );
    });

    it('rejects a concurrency that is not a positive integer', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();
      matador = new Matador({ transport, topology, schema: {} });
      await matador.start();

      for (const concurrency of [0, -1, 1.5, Number.NaN]) {
        await expect(matador.sendMany([], { concurrency })).rejects.toThrow(
          InvalidSendManyConcurrencyError,
        );
      }
    });
  });

  describe('send', () => {
    it('should throw if not started', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      const event = new UserCreatedEvent({
        userId: '123',
        email: 'test@example.com',
      });

      await expect(matador.send(event)).rejects.toThrow(
        'Matador has not been started',
      );
    });

    it('should send events to transport', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      const event = new UserCreatedEvent({
        userId: '123',
        email: 'test@example.com',
      });

      const result = await matador.send(event);

      expect(result.subscribersSent).toBe(1);
      expect(result.errors).toHaveLength(0);
    });

    it('should send events using class + data shorthand', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      // Use the shorthand: send(EventClass, data)
      const result = await matador.send(UserCreatedEvent, {
        userId: '123',
        email: 'test@example.com',
      });

      expect(result.subscribersSent).toBe(1);
      expect(result.errors).toHaveLength(0);
    });

    it('should create one envelope per subscriber', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const sub1 = createSubscriber({
        name: 'sub-1',
        description: 'Subscriber 1',
        callback: async () => {},
      });
      const sub2 = createSubscriber({
        name: 'sub-2',
        description: 'Subscriber 2',
        callback: async () => {},
      });
      const sub3 = createSubscriber({
        name: 'sub-3',
        description: 'Subscriber 3',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [sub1, sub2, sub3]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      const event = new UserCreatedEvent({
        userId: '123',
        email: 'test@example.com',
      });

      const result = await matador.send(event);

      expect(result.subscribersSent).toBe(3);
    });

    it('should include correlation ID in send', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      const event = new UserCreatedEvent({
        userId: '123',
        email: 'test@example.com',
      });

      const result = await matador.send(event, {
        correlationId: 'request-456',
      });

      expect(result.subscribersSent).toBe(1);
    });

    it('should throw SomeSendError when transport send fails', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      const sendError = new Error('Network timeout');
      transport.send = mock(async () => {
        throw sendError;
      });

      const thrown = await matador
        .send(
          new UserCreatedEvent({ userId: '123', email: 'test@example.com' }),
          { buffer: false },
        )
        .catch((e) => e);

      expect(thrown).toBeInstanceOf(SomeSendError);
      expect(thrown.eventKey).toBe(UserCreatedEvent.key);
      expect(thrown.errors).toHaveLength(1);
      expect(thrown.errors[0]?.subscriberName).toBe('handle-user');
      expect(thrown.errors[0]?.queue).toBe('matador.test.events');
      expect(thrown.errors[0]?.error).toBeInstanceOf(TransportSendError);
      expect(thrown.errors[0]?.error.cause).toBe(sendError);
    });
  });

  describe('shutdown', () => {
    it('should gracefully shutdown', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();
      await matador.shutdown();

      expect(matador.isConnected()).toBe(false);
    });

    it('should be idempotent', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();
      await matador.shutdown();
      await matador.shutdown(); // Should not throw

      expect(matador.isConnected()).toBe(false);
    });

    it('should reject send after shutdown initiated', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      // Initiate shutdown but don't await
      const shutdownPromise = matador.shutdown();

      const event = new UserCreatedEvent({
        userId: '123',
        email: 'test@example.com',
      });

      // Send should fail during/after shutdown
      await shutdownPromise;

      expect(matador.send(event)).rejects.toThrow();
    });
  });

  describe('stopReceiving', () => {
    it('should return false when not started', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      const result = await matador.stopReceiving();

      expect(result).toBe(false);
    });

    it('should return true when started and stop receiving messages', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      const result = await matador.stopReceiving();

      expect(result).toBe(true);
      expect(matador.isConnected()).toBe(true);
    });

    it('should return false when called twice', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      const result1 = await matador.stopReceiving();
      const result2 = await matador.stopReceiving();

      expect(result1).toBe(true);
      expect(result2).toBe(false);
    });

    it('should allow shutdown after stopReceiving', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();
      await matador.stopReceiving();
      await matador.shutdown();

      expect(matador.isConnected()).toBe(false);
    });

    it('should allow sending events after stopReceiving but before shutdown', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      // stopReceiving() unsubscribes this instance's own handler. With a real
      // broker, the queue would still exist independently (another replica,
      // or this instance after restart, could pick the message up) — simulate
      // that here with a subscription outside Matador's own lifecycle so
      // LocalTransport still has somewhere to deliver to.
      await transport.subscribe('matador.test.events', async () => {});

      await matador.stopReceiving();

      const event = new UserCreatedEvent({
        userId: '123',
        email: 'test@example.com',
      });

      const result = await matador.send(event);

      expect(result.subscribersSent).toBe(1);
    });
  });

  describe('idle state', () => {
    it('should report idle when no processing', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      expect(matador.isIdle()).toBe(true);
    });

    it('should return handlers state', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      const state = matador.getHandlersState();

      expect(state.isIdle).toBe(true);
      expect(state.eventsBeingProcessed).toBe(0);
      expect(state.eventsBeingEnqueued).toBe(0);
    });

    it('should wait for idle', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({ transport, topology, schema });

      await matador.start();

      const isIdle = await matador.waitForIdle(1000);
      expect(isIdle).toBe(true);
    });
  });

  describe('consuming from queues', () => {
    it('should subscribe to specified queues', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .addQueue('notifications')
        .build();

      const subscriber = createSubscriber({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [subscriber]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      expect(matador.isConnected()).toBe(true);
    });
  });

  describe('start() race between subscribing and marking started', () => {
    it('should allow send() from a subscriber callback fired while start() is still subscribing later queues', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .addQueue('notifications')
        .build();

      let sendError: unknown;
      const userSub = createSubscriber<UserCreatedEvent>({
        name: 'handle-user',
        description: 'Handles user events',
        callback: async (_envelope, context) => {
          try {
            await context.matador.send(OrderPlacedEvent, {
              orderId: 'order-1',
              amount: 100,
            });
          } catch (err) {
            sendError = err;
          }
        },
      });
      const orderSub = createSubscriber<OrderPlacedEvent>({
        name: 'handle-order',
        description: 'Handles order events',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [UserCreatedEvent.key]: [UserCreatedEvent, [userSub]],
        [OrderPlacedEvent.key]: [OrderPlacedEvent, [orderSub]],
      };

      // Simulates a broker delivering a message on the first subscribed
      // queue before subscribe() has resolved for a later queue - the
      // exact window in which `started` used to still be false.
      let capturedHandler: MessageHandler | undefined;
      let releaseSecondSubscribe: (() => void) | undefined;
      const secondSubscribeGate = new Promise<void>((resolve) => {
        releaseSecondSubscribe = resolve;
      });

      const raceTransport: Transport = {
        name: 'race-transport',
        capabilities: {
          deliveryModes: ['at-least-once'],
          delayedMessages: false,
          deadLetterRouting: 'native',
          attemptTracking: true,
          concurrencyModel: 'prefetch',
          ordering: 'none',
          priorities: false,
        },
        isConnected: () => true,
        connect: mock(async () => {}),
        disconnect: mock(async () => {}),
        send: mock(async () => 'race-transport'),
        subscribe: mock(async (queueName: string, handler: MessageHandler) => {
          if (queueName === 'matador.test.notifications') {
            await secondSubscribeGate;
          } else {
            capturedHandler = handler;
          }
          return { unsubscribe: mock(async () => {}), isActive: true };
        }),
        applyTopology: mock(async () => {}),
        complete: mock(async () => {}),
      };

      matador = new Matador({
        transport: raceTransport,
        topology,
        schema,
        consumeFrom: ['events', 'notifications'],
      });

      const startPromise = matador.start();

      // Wait for the first queue's subscribe() to resolve and capture its
      // handler, while the second queue's subscribe() is still pending.
      while (!capturedHandler) {
        await new Promise((resolve) => setTimeout(resolve, 0));
      }

      const envelope = createDummyEnvelope(
        new UserCreatedEvent({ userId: '123', email: 'test@example.com' }),
        { targetSubscriber: 'handle-user' },
      );

      await capturedHandler?.(envelope, {
        handle: 'msg-1',
        redelivered: false,
        attemptNumber: 1,
        deliveryCount: 1,
        sourceQueue: 'matador.test.events',
        sourceTransport: 'race-transport',
      });

      expect(sendError).toBeUndefined();

      releaseSecondSubscribe?.();
      await startPromise;
    });
  });

  describe('self-dispatch during graceful shutdown (stopReceiving)', () => {
    it('LOCAL transport only: a self-dispatched follow-up should still be delivered after stopReceiving()', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const received: string[] = [];
      let releaseGate: (() => void) | undefined;
      const gate = new Promise<void>((resolve) => {
        releaseGate = resolve;
      });
      let markStarted: (() => void) | undefined;
      const started = new Promise<void>((resolve) => {
        markStarted = resolve;
      });

      const stepOneSub = createSubscriber<StepOneEvent>({
        name: 'step-one-handler',
        description: 'Handles step one',
        callback: async (envelope, context) => {
          markStarted?.();
          await gate;
          await context.matador.send(StepTwoEvent, { id: envelope.data.id });
        },
      });
      const stepTwoSub = createSubscriber<StepTwoEvent>({
        name: 'step-two-handler',
        description: 'Handles step two',
        callback: async (envelope) => {
          received.push(envelope.data.id);
        },
      });

      const schema: MatadorSchema = {
        [StepOneEvent.key]: [StepOneEvent, [stepOneSub]],
        [StepTwoEvent.key]: [StepTwoEvent, [stepTwoSub]],
      };

      matador = new Matador({
        transport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      void matador.send(StepOneEvent, { id: 'abc' });
      await started;

      // Graceful shutdown begins while step-one is still in flight.
      await matador.stopReceiving();

      // The in-flight handler now self-dispatches its follow-up event.
      releaseGate?.();
      await new Promise((resolve) => setTimeout(resolve, 50));

      // LocalTransport is process-local — no other consumer could ever pick
      // this up, so it should still be delivered here.
      expect(received).toEqual(['abc']);
    });

    it('MULTI transport (external primary + local fallback): a dispatched event that falls back to local should still be delivered after stopReceiving()', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const received: string[] = [];
      let releaseGate: (() => void) | undefined;
      const gate = new Promise<void>((resolve) => {
        releaseGate = resolve;
      });
      let markStarted: (() => void) | undefined;
      const started = new Promise<void>((resolve) => {
        markStarted = resolve;
      });

      // Always-failing "external" transport, forcing every send to fall
      // back to the local transport below.
      const externalMock: Transport = {
        name: 'rabbitmq',
        capabilities: {
          deliveryModes: ['at-least-once'],
          delayedMessages: false,
          deadLetterRouting: 'native',
          attemptTracking: true,
          concurrencyModel: 'prefetch',
          ordering: 'none',
          priorities: false,
        },
        isConnected: () => true,
        connect: mock(async () => {}),
        disconnect: mock(async () => {}),
        send: mock(async () => {
          throw new Error('RabbitMQ down');
        }),
        subscribe: mock(async () => ({
          unsubscribe: mock(async () => {}),
          isActive: true,
        })),
        applyTopology: mock(async () => {}),
        complete: mock(async () => {}),
      };

      const localTransport = new LocalTransport();
      const multiTransport = new MultiTransport({
        transports: [externalMock, localTransport],
      });

      const stepOneSub = createSubscriber<StepOneEvent>({
        name: 'step-one-handler',
        description: 'Handles step one',
        callback: async (envelope, context) => {
          markStarted?.();
          await gate;
          await context.matador.send(StepTwoEvent, { id: envelope.data.id });
        },
      });
      const stepTwoSub = createSubscriber<StepTwoEvent>({
        name: 'step-two-handler',
        description: 'Handles step two',
        callback: async (envelope) => {
          received.push(envelope.data.id);
        },
      });

      const schema: MatadorSchema = {
        [StepOneEvent.key]: [StepOneEvent, [stepOneSub]],
        [StepTwoEvent.key]: [StepTwoEvent, [stepTwoSub]],
      };

      matador = new Matador({
        transport: multiTransport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();

      void matador.send(StepOneEvent, { id: 'abc' });
      await started;

      await matador.stopReceiving();

      releaseGate?.();
      await new Promise((resolve) => setTimeout(resolve, 50));

      // The follow-up falls back to the local transport. Local is
      // process-local — no other consumer could ever pick it up — so it
      // should still be delivered here, even though the external transport's
      // own subscription was (correctly) cut off immediately.
      expect(received).toEqual(['abc']);
    });

    it('RABBIT-like (external) transport only: send() after stopReceiving() should still succeed regardless of local subscription state', async () => {
      const topology = TopologyBuilder.create()
        .withNamespace('test')
        .addQueue('events')
        .build();

      const subscriber = createSubscriber({
        name: 'step-one-handler',
        description: 'Handles step one',
        callback: async () => {},
      });

      const schema: MatadorSchema = {
        [StepOneEvent.key]: [StepOneEvent, [subscriber]],
      };

      const externalTransport: Transport = {
        name: 'rabbitmq',
        capabilities: {
          deliveryModes: ['at-least-once'],
          delayedMessages: false,
          deadLetterRouting: 'native',
          attemptTracking: true,
          concurrencyModel: 'prefetch',
          ordering: 'none',
          priorities: false,
        },
        isConnected: () => true,
        connect: mock(async () => {}),
        disconnect: mock(async () => {}),
        send: mock(async () => 'rabbitmq'),
        subscribe: mock(async () => ({
          unsubscribe: mock(async () => {}),
          isActive: true,
        })),
        applyTopology: mock(async () => {}),
        complete: mock(async () => {}),
      };

      matador = new Matador({
        transport: externalTransport,
        topology,
        schema,
        consumeFrom: ['events'],
      });

      await matador.start();
      await matador.stopReceiving();

      const result = await matador.send(StepOneEvent, { id: 'xyz' });

      // A real broker doesn't need an active local consumer to accept a
      // publish — another replica (or this instance, once it stops
      // pretending to be shut down) could still consume it later. This case
      // is not part of the bug — included as a contrast baseline.
      expect(result.subscribersSent).toBe(1);
      expect(result.errors).toHaveLength(0);
    });
  });
});
