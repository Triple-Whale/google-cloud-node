/*!
 * Copyright 2019 Google Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import * as assert from 'assert';
import {describe, it, before, beforeEach, afterEach} from 'mocha';
import {grpc} from 'google-gax';
import {proxyquire} from 'google-test-utils';
import * as sinon from 'sinon';
import {Duplex, PassThrough} from 'stream';
import * as defer from 'p-defer';
import {promisify} from 'util';
import * as crypto from 'node:crypto';

import * as messageTypes from '../src/message-stream';
import {Subscriber} from '../src/subscriber';
import {defaultOptions} from '../src/default-options';
import {Duration} from '../src/temporal';
import {TestUtils} from './test-utils';

const FAKE_STREAMING_PULL_TIMEOUT = 123456789;
const FAKE_CLIENT_CONFIG = {
  interfaces: {
    'google.pubsub.v1.Subscriber': {
      methods: {
        StreamingPull: {
          timeout_millis: FAKE_STREAMING_PULL_TIMEOUT,
        },
      },
    },
  },
};

interface StreamState {
  highWaterMark: number;
}

interface StreamOptions {
  objectMode?: boolean;
  highWaterMark?: number;
}

interface StreamingPullOptions {
  deadline: number;
}

class FakePassThrough extends PassThrough {
  options: StreamOptions;
  constructor(options: StreamOptions) {
    super(options);
    this.options = options;
  }
}

interface AccessReadableState {
  _readableState: StreamState;
}

class FakeGrpcStream extends Duplex {
  options: StreamingPullOptions;
  constructor(options: StreamingPullOptions) {
    super({objectMode: true});
    this.options = options;
  }

  get readableState(): StreamState {
    return (this as unknown as AccessReadableState)._readableState;
  }

  cancel(): void {
    const status = {
      code: 1,
      details: 'Canceled.',
      metadata: new grpc.Metadata(),
    };

    process.nextTick(() => {
      this.emit('status', status);
      this.end();
    });
  }
  _write(chunk: object, encoding: string, callback: Function): void {
    callback();
  }
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  _read(size: number): void {}
}

class FakeGaxClient {
  client: FakeGrpcClient;
  subscriberStub: Promise<FakeGrpcClient>;
  constructor() {
    this.client = new FakeGrpcClient();
    this.subscriberStub = this.getSubscriberStub();
  }
  initialize() {
    return this.subscriberStub;
  }
  async getSubscriberStub(): Promise<FakeGrpcClient> {
    return this.client;
  }
}

class FakeGrpcClient {
  deadline?: number;
  streams = [] as FakeGrpcStream[];
  streamingPull(options: StreamingPullOptions): FakeGrpcStream {
    const stream = new FakeGrpcStream(options);
    this.streams.push(stream);
    return stream;
  }
  waitForReady(deadline: number, callback: (err?: Error) => void): void {
    this.deadline = deadline;
    callback();
  }
}

class FakeSubscriber {
  name: string;
  ackDeadline: number;
  maxMessages: number;
  maxBytes: number;
  client: FakeGaxClient;
  constructor(client: FakeGaxClient) {
    this.name = crypto.randomUUID();
    this.ackDeadline = Math.floor(Math.random() * 600);
    this.maxMessages = 20;
    this.maxBytes = 4000;
    this.client = client;
  }
  async getClient(): Promise<FakeGaxClient> {
    return this.client;
  }
}

describe('MessageStream', () => {
  const sandbox = sinon.createSandbox();

  let client: FakeGrpcClient;
  let subscriber: Subscriber;

  // tslint:disable-next-line variable-name
  let MessageStream: typeof messageTypes.MessageStream;
  let messageStream: messageTypes.MessageStream;

  let now: number;

  before(() => {
    MessageStream = proxyquire('../src/message-stream.js', {
      stream: {PassThrough: FakePassThrough},
      './v1-old/subscriber_client_config.json': FAKE_CLIENT_CONFIG,
    }).MessageStream;
  });

  beforeEach(async () => {
    now = Date.now();
    TestUtils.useFakeTimers(sandbox, now);

    const gaxClient = new FakeGaxClient();
    client = gaxClient.client; // we hit the grpc client directly
    subscriber = new FakeSubscriber(gaxClient) as {} as Subscriber;
    messageStream = new MessageStream(subscriber);
    await messageStream.start();
  });

  afterEach(() => {
    messageStream.destroy();
    sandbox.clock.restore();
    sandbox.restore();
  });

  describe('initialization', () => {
    it('should create an object mode stream', () => {
      const expectedOptions = {
        objectMode: true,
        highWaterMark: 0,
      };
      assert.deepStrictEqual(
        (messageStream as {} as FakePassThrough).options,
        expectedOptions,
      );
    });

    it('should respect the highWaterMark option', () => {
      const highWaterMark = 3;
      const ms = new MessageStream(subscriber, {highWaterMark});

      const expectedOptions = {
        objectMode: true,
        highWaterMark,
      };

      assert.deepStrictEqual(
        (ms as {} as FakePassThrough).options,
        expectedOptions,
      );
    });

    it('should set destroyed to false', () => {
      assert.strictEqual(messageStream.destroyed, false);
    });

    describe('options', () => {
      describe('defaults', () => {
        it('should default highWaterMark to 0', () => {
          client.streams.forEach(stream => {
            assert.strictEqual(stream.readableState.highWaterMark, 0);
          });
        });

        it('should default maxStreams', () => {
          assert.strictEqual(
            client.streams.length,
            defaultOptions.subscription.maxStreams,
          );
        });

        it('should pull pullTimeouts default from config file', () => {
          const expectedDeadline = now + FAKE_STREAMING_PULL_TIMEOUT;

          client.streams.forEach(stream => {
            const deadline = stream.options.deadline;
            assert.strictEqual(deadline, expectedDeadline);
          });
        });

        it('should default timeout to 5 minutes', () => {
          const expectedTimeout = now + 60000 * 5;

          // Floating point calcuations in Duration might make this a few
          // microseconds off.
          assert.ok(Math.abs(client.deadline! - expectedTimeout) < 10);
        });
      });

      describe('user options', () => {
        beforeEach(() => {
          messageStream.destroy();
          client.streams.length = 0;
          delete client.deadline;
        });

        it('should respect the highWaterMark option', async () => {
          const highWaterMark = 3;

          messageStream = new MessageStream(subscriber, {highWaterMark});
          await messageStream.start();

          await promisify(process.nextTick)();

          assert.strictEqual(
            client.streams.length,
            defaultOptions.subscription.maxStreams,
          );

          client.streams.forEach(stream => {
            assert.strictEqual(
              stream.readableState.highWaterMark,
              highWaterMark,
            );
          });
        });

        it('should respect the maxStreams option', async () => {
          const maxStreams = 3;

          messageStream = new MessageStream(subscriber, {maxStreams});
          await messageStream.start();

          await promisify(process.nextTick)();
          assert.strictEqual(client.streams.length, maxStreams);
        });

        it('should respect the timeout option', async () => {
          const timeout = 12345;
          messageStream = new MessageStream(subscriber, {timeout});
          await messageStream.start();

          await promisify(process.nextTick)();
          assert.strictEqual(client.deadline, now + timeout);
        });
      });
    });
  });

  describe('pause and resume', () => {
    it('should pause delivery and drain responses before retrying', async () => {
      const received: object[] = [];
      const responses = client.streams.map((_, index) => ({index}));
      const streamCount = client.streams.length;
      messageStream.on('data', response => received.push(response));

      messageStream.pause();
      client.streams.forEach((stream, index) => stream.push(responses[index]));
      client.streams[0].emit('status', {code: grpc.status.UNAVAILABLE});
      await promisify(process.nextTick)();

      assert.deepStrictEqual(received, []);
      assert.strictEqual(client.streams.length, streamCount);
      client.streams.forEach(stream =>
        assert.strictEqual(stream.isPaused(), true),
      );

      messageStream.resume();
      await promisify(process.nextTick)();

      assert.deepStrictEqual(received, responses);
      sandbox.clock.tick(200);
      await promisify(process.nextTick)();
      assert.strictEqual(client.streams.length, streamCount + 1);
      assert.strictEqual(client.streams[streamCount].isPaused(), false);
    });

    it('should pause replacements created after client acquisition', async () => {
      const received: object[] = [];
      messageStream.on('data', response => received.push(response));

      const clientReady = defer();
      const getClient = subscriber.getClient.bind(subscriber);
      const getClientStub = sandbox
        .stub(subscriber, 'getClient')
        .callsFake(async () => {
          await clientReady.promise;
          return getClient();
        });
      const streamCount = client.streams.length;
      client.streams[0].emit('status', {code: grpc.status.UNAVAILABLE});
      await promisify(process.nextTick)();
      sandbox.clock.tick(200);
      assert.strictEqual(getClientStub.callCount, 1);

      messageStream.pause();
      clientReady.resolve();
      await promisify(process.nextTick)();

      assert.strictEqual(client.streams.length, streamCount + 1);
      const replacement = client.streams[streamCount];
      assert.strictEqual(replacement.isPaused(), true);
      const response = {};
      replacement.push(response);
      await promisify(process.nextTick)();
      assert.deepStrictEqual(received, []);

      messageStream.resume();
      await promisify(process.nextTick)();
      assert.deepStrictEqual(received, [response]);
      assert.strictEqual(client.streams.length, streamCount + 1);
    });
  });

  describe('flow control', () => {
    beforeEach(() => {
      messageStream.destroy();
      client.streams.length = 0;
    });

    const allocations = [
      {
        name: 'divide explicit limits between streams',
        maxMessages: 100,
        maxBytes: 1000,
        maxStreams: 2,
        streams: 2,
        messages: 50,
        bytes: 500,
      },
      {
        name: 'divide the defaults between five streams',
        maxMessages: 1000,
        maxBytes: 524288000,
        maxStreams: 5,
        streams: 5,
        messages: 200,
        bytes: 104857600,
      },
      {
        name: 'give one stream the entire default limits',
        maxMessages: 1000,
        maxBytes: 524288000,
        maxStreams: 1,
        streams: 1,
        messages: 1000,
        bytes: 524288000,
      },
      {
        name: 'leave message and byte remainders unused',
        maxMessages: 1000,
        maxBytes: 524288000,
        maxStreams: 3,
        streams: 3,
        messages: 333,
        bytes: 174762666,
      },
      {
        name: 'limit the stream count to the message budget',
        maxMessages: 3,
        maxBytes: 1000,
        maxStreams: 5,
        streams: 3,
        messages: 1,
        bytes: 333,
      },
      {
        name: 'limit the stream count to the byte budget',
        maxMessages: 100,
        maxBytes: 1,
        maxStreams: 5,
        streams: 1,
        messages: 100,
        bytes: 1,
      },
    ];

    for (const allocation of allocations) {
      it(`should ${allocation.name}`, async () => {
        subscriber.maxMessages = allocation.maxMessages;
        subscriber.maxBytes = allocation.maxBytes;
        const spy = sandbox.spy(FakeGrpcStream.prototype, 'write');

        messageStream = new MessageStream(subscriber, {
          maxStreams: allocation.maxStreams,
        });
        await messageStream.start();

        assert.strictEqual(client.streams.length, allocation.streams);
        assert.strictEqual(spy.callCount, allocation.streams);
        for (const call of spy.getCalls()) {
          const request = call.args[0] as {
            maxOutstandingMessages: number;
            maxOutstandingBytes: number;
          };
          assert.strictEqual(
            request.maxOutstandingMessages,
            allocation.messages,
          );
          assert.strictEqual(request.maxOutstandingBytes, allocation.bytes);
        }
      });
    }

    it('should disable server flow control in legacy mode', async () => {
      subscriber.useLegacyFlowControl = true;
      const spy = sandbox.spy(FakeGrpcStream.prototype, 'write');

      messageStream = new MessageStream(subscriber);
      await messageStream.start();

      for (const call of spy.getCalls()) {
        const request = call.args[0] as {
          maxOutstandingMessages: number;
          maxOutstandingBytes: number;
        };
        assert.strictEqual(request.maxOutstandingMessages, 0);
        assert.strictEqual(request.maxOutstandingBytes, 0);
      }
    });

    it('should retain opening quotas on replacement until reopened', async () => {
      subscriber.maxMessages = 100;
      subscriber.maxBytes = 1000;
      messageStream = new MessageStream(subscriber, {maxStreams: 2});
      await messageStream.start();
      messageStream.on('data', () => {});

      subscriber.maxMessages = 20;
      subscriber.maxBytes = 200;
      const spy = sandbox.spy(FakeGrpcStream.prototype, 'write');
      const [stream] = client.streams;
      stream.emit('status', {code: grpc.status.UNAVAILABLE});
      stream.push(null);
      await promisify(process.nextTick)();
      await sandbox.clock.tickAsync(200);

      assert.strictEqual(client.streams.length, 3);
      assert.strictEqual(spy.callCount, 1);
      let request = spy.firstCall.args[0] as {
        maxOutstandingMessages: number;
        maxOutstandingBytes: number;
      };
      assert.strictEqual(request.maxOutstandingMessages, 50);
      assert.strictEqual(request.maxOutstandingBytes, 500);

      messageStream.destroy();
      spy.resetHistory();
      messageStream = new MessageStream(subscriber, {maxStreams: 2});
      await messageStream.start();

      assert.strictEqual(spy.callCount, 2);
      for (const call of spy.getCalls()) {
        request = call.args[0] as typeof request;
        assert.strictEqual(request.maxOutstandingMessages, 10);
        assert.strictEqual(request.maxOutstandingBytes, 100);
      }
    });
  });

  describe('destroy', () => {
    it('should noop if already destroyed', done => {
      messageStream.on('close', done);

      messageStream.destroy();
      messageStream.destroy();
    });

    it('should set destroyed to true', () => {
      messageStream.destroy();
      assert.strictEqual(messageStream.destroyed, true);
    });

    it('should stop keeping the streams alive', () => {
      const frequency = 30000;
      const stubs = client.streams.map(stream => {
        return sandbox.stub(stream, 'write').throws();
      });

      messageStream.destroy();
      sandbox.clock.tick(frequency * 2); // for good measure

      stubs.forEach(stub => {
        assert.strictEqual(stub.callCount, 0);
      });
    });

    it('should not start keepalive after destruction during client acquisition', async () => {
      messageStream.destroy();
      client.streams.length = 0;
      const clientReady = defer();
      const getClient = subscriber.getClient.bind(subscriber);
      sandbox.stub(subscriber, 'getClient').callsFake(async () => {
        await clientReady.promise;
        return getClient();
      });
      const intervalStub = sandbox.spy(global, 'setInterval');
      messageStream = new MessageStream(subscriber);
      const starting = messageStream.start();

      messageStream.destroy();
      clientReady.resolve();
      await starting;

      assert.strictEqual(client.streams.length, 0);
      assert.strictEqual(intervalStub.callCount, 0);
    });

    it('should not replace streams after destruction during client acquisition', async () => {
      const clientReady = defer();
      const getClient = subscriber.getClient.bind(subscriber);
      const getClientStub = sandbox
        .stub(subscriber, 'getClient')
        .callsFake(async () => {
          await clientReady.promise;
          return getClient();
        });
      const streamCount = client.streams.length;
      client.streams[0].emit('status', {code: grpc.status.UNAVAILABLE});
      await promisify(process.nextTick)();
      sandbox.clock.tick(200);
      assert.strictEqual(getClientStub.callCount, 1);

      messageStream.destroy();
      clientReady.resolve();
      await promisify(process.nextTick)();

      assert.strictEqual(client.streams.length, streamCount);
    });

    it('should unpipe and cancel all underlying streams', async () => {
      const stubs = [
        ...client.streams.map(stream => {
          return sandbox.stub(stream, 'unpipe').withArgs(messageStream);
        }),
        ...client.streams.map(stream => {
          return sandbox.stub(stream, 'cancel');
        }),
      ];

      client.streams[0].emit('status', {code: grpc.status.UNAVAILABLE});
      messageStream.destroy();
      await promisify(process.nextTick)();

      stubs.forEach(stub => {
        assert.strictEqual(stub.callCount, 1);
      });
      assert.strictEqual(sandbox.clock.countTimers(), 0);
    });
  });

  describe('pull stream lifecycle', () => {
    describe('initialization', () => {
      it('should pipe to the message stream', done => {
        const fakeResponses = [{}, {}, {}, {}, {}];
        const received: object[] = [];

        messageStream
          .on('data', (chunk: Buffer) => received.push(chunk))
          .on('end', () => {
            assert.deepStrictEqual(received, fakeResponses);
            done();
          });

        client.streams.forEach((stream, i) => stream.push(fakeResponses[i]));
        process.nextTick(() => messageStream.end());
      });

      it('should not end the message stream', done => {
        messageStream
          .on('data', () => {})
          .on('end', () => {
            done(new Error('Should not be called.'));
          });

        client.streams.forEach(stream => stream.push(null));
        process.nextTick(done);
      });
    });

    describe('on error', () => {
      it('should destroy the stream if unable to get client', async () => {
        const fakeError = new Error('err');

        sandbox.stub(subscriber, 'getClient').rejects(fakeError);

        const ms = new MessageStream(subscriber);

        const prom = defer();
        ms.on('error', err => {
          assert.strictEqual(err, fakeError);
          assert.strictEqual(ms.destroyed, true);
          prom.resolve();
        });

        await ms.start();
        await prom.promise;
      });

      it('should destroy the stream if unable to connect to channel', async () => {
        const stub = sandbox.stub(client, 'waitForReady');
        const ms = new MessageStream(subscriber);
        const fakeError = new Error('err');
        const expectedMessage = 'Failed to connect to channel. Reason: err';

        const prom = defer();
        ms.on('error', (err: grpc.ServiceError) => {
          assert.strictEqual(err.code, 2);
          assert.strictEqual(err.message, expectedMessage);
          assert.strictEqual(ms.destroyed, true);
          prom.resolve();
        });

        stub.callsFake((_, callback) => {
          _;
          process.nextTick(() => callback(fakeError));
        });

        await ms.start();

        await prom.promise;
      });

      it('should give a deadline error if waitForReady times out', async () => {
        const stub = sandbox.stub(client, 'waitForReady');
        const ms = new MessageStream(subscriber);
        const fakeError = new Error('Failed to connect before the deadline');

        const prom = defer();
        ms.on('error', (err: grpc.ServiceError) => {
          assert.strictEqual(err.code, 4);
          prom.resolve();
        });

        stub.callsFake((_, callback) => {
          _;
          process.nextTick(() => callback(fakeError));
        });

        await ms.start();
        await prom.promise;
      });

      it('should emit non-status errors', done => {
        const fakeError = new Error('err');

        messageStream.on('error', err => {
          assert.strictEqual(err, fakeError);
          done();
        });

        client.streams[0].emit('error', fakeError);
      });

      it('should ignore status errors', done => {
        const [stream] = client.streams;
        const status = {code: 0};

        messageStream.on('error', done);
        stream.emit('error', status);
        stream.emit('status', status);

        process.nextTick(done);
      });

      it('should ignore errors that come in after the status', done => {
        const [stream] = client.streams;

        messageStream.on('error', done);
        stream.emit('status', {code: 0});
        stream.emit('error', {code: 2});

        process.nextTick(done);
      });
    });

    describe('on status', () => {
      it('should wait for end to fire before creating a new stream', done => {
        const [stream] = client.streams;
        const expectedCount = stream.listenerCount('end') + 1;

        messageStream.on('error', done);

        stream.emit('status', {code: 2});
        assert.strictEqual(stream.listenerCount('end'), expectedCount);

        stream.push(null);
        process.nextTick(() => {
          assert.strictEqual(client.streams.length, 5);
          done();
        });
      });

      it('should create a new stream if stream already ended', done => {
        const [stream] = client.streams;

        messageStream.on('error', done);
        stream.push(null);

        process.nextTick(() => {
          const count = stream.listenerCount('end');

          stream.emit('status', {code: 2});
          assert.strictEqual(stream.listenerCount('end'), count);

          process.nextTick(() => {
            assert.strictEqual(client.streams.length, 5);
            done();
          });
        });
      });

      it('should destroy the msg stream if status is not retryable', done => {
        const fakeStatus = {
          code: 5,
          details: 'Err',
        };

        messageStream.on('error', (err: grpc.ServiceError) => {
          assert(err instanceof Error);
          assert.strictEqual(err.code, fakeStatus.code);
          assert.strictEqual(err.message, fakeStatus.details);
          assert.strictEqual(messageStream.destroyed, true);
          done();
        });

        client.streams.forEach(stream => {
          stream.emit('status', fakeStatus);
          stream.push(null);
        });
      });
    });

    describe('keeping streams alive', () => {
      it('should set protocolVersion in the initial packet', async () => {
        // The special handling for messageStream and the spy below are
        // so that we can test the initial message.
        messageStream.destroy();

        const spy = sandbox.spy(FakeGrpcStream.prototype, 'write');
        const ms = new MessageStream(subscriber);
        await ms.start();

        assert.strictEqual(spy.callCount, 5);
        const {args} = spy.firstCall;
        const request = args[0] as {protocolVersion?: string | number};

        assert.strictEqual(String(request.protocolVersion), '1');

        ms.destroy();
      });

      it('should keep the streams alive', () => {
        const frequency = 30000;
        const stubs = client.streams.map(stream => {
          return sandbox.stub(stream, 'write');
        });

        sandbox.clock.tick(frequency * 1.5);

        stubs.forEach(stub => {
          const [data] = stub.lastCall.args;
          assert.deepStrictEqual(data, {});
        });
      });

      it('should suspend response deadlines while paused', async () => {
        const cancelSpies = client.streams.map(stream =>
          sandbox.spy(stream, 'cancel'),
        );
        const writeSpies = client.streams.map(stream =>
          sandbox.spy(stream, 'write'),
        );
        const received: object[] = [];
        messageStream.on('data', response => received.push(response));

        sandbox.clock.tick(30000);
        messageStream.pause();
        client.streams.forEach(stream => stream.push({}));
        await promisify(process.nextTick)();
        sandbox.clock.tick(60000);

        assert.deepStrictEqual(received, []);
        cancelSpies.forEach(spy => assert.strictEqual(spy.callCount, 0));
        writeSpies.forEach(spy => assert.strictEqual(spy.callCount, 3));

        messageStream.resume();
        await promisify(process.nextTick)();
        assert.strictEqual(received.length, client.streams.length);

        // Once reads resume, a missing response must still close the stream.
        sandbox.clock.tick(45000);
        cancelSpies.forEach(spy => assert.strictEqual(spy.callCount, 1));
      });

      it('should close stream if no data received for 15 seconds after keepalive', async () => {
        messageStream.destroy();
        client.streams.length = 0;

        const ms = new MessageStream(subscriber);
        await ms.start();

        const cancelSpies = client.streams.map(s => sandbox.spy(s, 'cancel'));

        // wait for keepalive ping (30s) + 15s timeout
        sandbox.clock.tick(45000);

        cancelSpies.forEach(spy => {
          assert.strictEqual(spy.callCount, 1);
        });

        ms.destroy();
      });

      it('should not close stream if data received within 15 seconds of keepalive', async () => {
        messageStream.destroy();

        const ms = new MessageStream(subscriber);
        await ms.start();

        const cancelSpies = client.streams.map(s => sandbox.spy(s, 'cancel'));

        sandbox.clock.tick(30000);

        // Simulating data prevents timeout
        client.streams.forEach(s => s.emit('data', {}));

        // Wait for 15s timeout to pass
        sandbox.clock.tick(15000);

        cancelSpies.forEach(spy => {
          assert.strictEqual(spy.callCount, 0);
        });

        ms.destroy();
      });

      it('should not close stream if paused when keepalive runs', async () => {
        messageStream.destroy();
        client.streams.length = 0;

        const ms = new MessageStream(subscriber);
        await ms.start();

        const writeSpies = client.streams.map(s => sandbox.spy(s, 'write'));
        const cancelSpies = client.streams.map(s => sandbox.spy(s, 'cancel'));

        ms.pause();

        // Wait for keepalive ping (30s) + 15s timeout
        sandbox.clock.tick(45000);

        writeSpies.forEach(spy => {
          assert.deepStrictEqual(spy.lastCall.args[0], {});
        });
        cancelSpies.forEach(spy => {
          assert.strictEqual(spy.callCount, 0);
        });

        ms.destroy();
      });

      it('should not close stream if paused after keepalive ping is sent', async () => {
        messageStream.destroy();
        client.streams.length = 0;

        const ms = new MessageStream(subscriber);
        await ms.start();

        const cancelSpies = client.streams.map(s => sandbox.spy(s, 'cancel'));

        // Trigger keepalive ping at 30s
        sandbox.clock.tick(30000);

        // Pause before server keepalive response arrives
        ms.pause();

        // Wait for 15s timeout window to pass
        sandbox.clock.tick(15000);

        cancelSpies.forEach(spy => {
          assert.strictEqual(spy.callCount, 0);
        });

        ms.destroy();
      });
    });

    describe('pause and resume', () => {
      it('should pause and resume all underlying streams', () => {
        const pauseSpies = client.streams.map(s => sandbox.spy(s, 'pause'));
        const resumeSpies = client.streams.map(s => sandbox.spy(s, 'resume'));

        messageStream.pause();

        pauseSpies.forEach((spy, i) => {
          assert.strictEqual(spy.callCount, 1);
          assert.strictEqual(client.streams[i].isPaused(), true);
        });

        messageStream.resume();

        resumeSpies.forEach((spy, i) => {
          assert.strictEqual(spy.callCount, 1);
          assert.strictEqual(client.streams[i].isPaused(), false);
        });
      });

      it('should pause newly replaced streams if message stream is paused', async () => {
        const [firstStream] = client.streams;
        firstStream.emit('status', {code: grpc.status.CANCELLED});

        await promisify(process.nextTick)();
        messageStream.pause();

        await sandbox.clock.tickAsync(1000);

        assert.strictEqual(client.streams.length, 6);
        const replacementStream = client.streams[5];
        assert.strictEqual(replacementStream.isPaused(), true);
      });
    });

    it('should allow updating the ack deadline', async () => {
      const stubs = client.streams.map(stream => {
        return sandbox.stub(stream, 'write');
      });

      messageStream.setStreamAckDeadline(Duration.from({seconds: 10}));

      const expected = {
        streamAckDeadlineSeconds: 10,
      };

      stubs.forEach(stub => {
        const [data] = stub.lastCall.args;
        assert.deepStrictEqual(data, expected);
      });
    });
  });
});
