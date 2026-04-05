import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { Channel, ConsumerGroup, Broker, matchTopic } from './mq.js';

describe('Channel', () => {
  it('publish and subscribe', () => {
    const ch = new Channel('test');
    let received;
    ch.subscribe(msg => { received = msg.data; });
    ch.publish('hello');
    assert.equal(received, 'hello');
  });
  it('multiple subscribers', () => {
    const ch = new Channel('test');
    const msgs = [];
    ch.subscribe(msg => msgs.push('a:' + msg.data));
    ch.subscribe(msg => msgs.push('b:' + msg.data));
    ch.publish('x');
    assert.deepStrictEqual(msgs, ['a:x', 'b:x']);
  });
  it('unsubscribe', () => {
    const ch = new Channel('test');
    let count = 0;
    const unsub = ch.subscribe(() => count++);
    ch.publish('a');
    unsub();
    ch.publish('b');
    assert.equal(count, 1);
  });
  it('pending messages', () => {
    const ch = new Channel('test');
    ch.publish('a');
    ch.publish('b');
    assert.equal(ch.pending.length, 2);
  });
});

describe('ConsumerGroup', () => {
  it('round-robin consumption', () => {
    const ch = new Channel('test');
    ch.publish('a'); ch.publish('b'); ch.publish('c');
    const received = { c1: [], c2: [] };
    const group = new ConsumerGroup('g1');
    group.addConsumer(msg => received.c1.push(msg.data));
    group.addConsumer(msg => received.c2.push(msg.data));
    group.consume(ch);
    assert.equal(received.c1.length + received.c2.length, 3);
  });
  it('acknowledges messages', () => {
    const ch = new Channel('test');
    ch.publish('a');
    const group = new ConsumerGroup('g1');
    group.addConsumer(() => {});
    group.consume(ch);
    assert.equal(ch.messages[0].acked, true);
  });
});

describe('Broker', () => {
  let broker;
  beforeEach(() => { broker = new Broker(); });

  it('publish and subscribe', () => {
    let received;
    broker.subscribe('events', msg => { received = msg.data; });
    broker.publish('events', { type: 'click' });
    assert.equal(received.type, 'click');
  });
  it('multiple topics', () => {
    const msgs = { a: [], b: [] };
    broker.subscribe('a', msg => msgs.a.push(msg.data));
    broker.subscribe('b', msg => msgs.b.push(msg.data));
    broker.publish('a', 1);
    broker.publish('b', 2);
    assert.deepStrictEqual(msgs.a, [1]);
    assert.deepStrictEqual(msgs.b, [2]);
  });
  it('stats', () => {
    broker.publish('a', 1);
    broker.publish('b', 2);
    assert.equal(broker.stats.channels, 2);
    assert.equal(broker.stats.totalMessages, 2);
  });
});

describe('Topic Matching', () => {
  it('exact match', () => { assert.ok(matchTopic('a.b.c', 'a.b.c')); });
  it('no match', () => { assert.ok(!matchTopic('a.b.c', 'a.b.d')); });
  it('wildcard *', () => { assert.ok(matchTopic('a.*.c', 'a.b.c')); assert.ok(!matchTopic('a.*.c', 'a.b.d')); });
  it('multi-level #', () => { assert.ok(matchTopic('a.#', 'a.b.c')); assert.ok(matchTopic('a.#', 'a')); });
  it('* single level only', () => { assert.ok(!matchTopic('a.*', 'a.b.c')); assert.ok(matchTopic('a.*', 'a.b')); });
});

describe('Dead Letter Queue', () => {
  it('processes expired messages', () => {
    const broker = new Broker();
    broker.publish('test', 'old', { ttl: 1 });
    // Wait for expiry
    const msg = broker.channel('test').messages[0];
    msg.timestamp -= 1000; // force expiry
    const moved = broker.processDeadLetters();
    assert.equal(moved, 1);
    assert.equal(broker.deadLetterQueue.length, 1);
  });
});
