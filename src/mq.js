// mq.js — Message Queue

let msgId = 0;

class Message {
  constructor(topic, data, options = {}) {
    this.id = ++msgId;
    this.topic = topic;
    this.data = data;
    this.timestamp = Date.now();
    this.ttl = options.ttl || 0;
    this.retries = 0;
    this.maxRetries = options.maxRetries || 3;
    this.acked = false;
  }
  get expired() { return this.ttl > 0 && Date.now() - this.timestamp > this.ttl; }
}

// ===== Channel =====
export class Channel {
  constructor(name) {
    this.name = name;
    this.subscribers = [];
    this.messages = [];
    this.deadLetterQueue = [];
  }

  subscribe(handler) {
    this.subscribers.push(handler);
    return () => { this.subscribers = this.subscribers.filter(s => s !== handler); };
  }

  publish(data, options) {
    const msg = new Message(this.name, data, options);
    this.messages.push(msg);
    for (const handler of this.subscribers) {
      try { handler(msg); }
      catch { /* ignore handler errors */ }
    }
    return msg;
  }

  get pending() { return this.messages.filter(m => !m.acked && !m.expired); }
}

// ===== Consumer Group =====
export class ConsumerGroup {
  constructor(name) { this.name = name; this.consumers = []; this.offset = 0; }
  
  addConsumer(handler) { this.consumers.push(handler); return this; }
  
  consume(channel) {
    const pending = channel.messages.slice(this.offset);
    for (const msg of pending) {
      if (msg.expired) { this.offset++; continue; }
      const consumer = this.consumers[this.offset % this.consumers.length];
      if (consumer) { consumer(msg); msg.acked = true; }
      this.offset++;
    }
  }
}

// ===== Broker =====
export class Broker {
  constructor() {
    this.channels = new Map();
    this.topicSubscribers = []; // { pattern, handler }
    this.deadLetterQueue = [];
  }

  channel(name) {
    if (!this.channels.has(name)) this.channels.set(name, new Channel(name));
    return this.channels.get(name);
  }

  publish(topic, data, options) {
    const ch = this.channel(topic);
    const msg = ch.publish(data, options);
    
    // Wildcard topic subscribers
    for (const { pattern, handler } of this.topicSubscribers) {
      if (matchTopic(pattern, topic)) {
        try { handler(msg); }
        catch { /* ignore */ }
      }
    }
    return msg;
  }

  subscribe(topic, handler) {
    if (topic.includes('*') || topic.includes('#')) {
      this.topicSubscribers.push({ pattern: topic, handler });
      return () => { this.topicSubscribers = this.topicSubscribers.filter(s => s.handler !== handler); };
    }
    return this.channel(topic).subscribe(handler);
  }

  // Request-reply pattern
  async request(topic, data, timeout = 5000) {
    return new Promise((resolve, reject) => {
      const replyTopic = `_reply.${Date.now()}.${Math.random().toString(36).slice(2)}`;
      const timer = setTimeout(() => reject(new Error('Timeout')), timeout);
      
      const unsub = this.subscribe(replyTopic, (msg) => {
        clearTimeout(timer);
        unsub();
        resolve(msg.data);
      });
      
      this.publish(topic, { ...data, replyTo: replyTopic });
    });
  }

  // Move unacked messages to DLQ
  processDeadLetters() {
    let moved = 0;
    for (const [, ch] of this.channels) {
      const dead = ch.messages.filter(m => !m.acked && (m.expired || m.retries >= m.maxRetries));
      for (const msg of dead) {
        this.deadLetterQueue.push(msg);
        moved++;
      }
      ch.messages = ch.messages.filter(m => !dead.includes(m));
    }
    return moved;
  }

  get stats() {
    let total = 0, acked = 0;
    for (const [, ch] of this.channels) {
      total += ch.messages.length;
      acked += ch.messages.filter(m => m.acked).length;
    }
    return { channels: this.channels.size, totalMessages: total, acked, deadLetters: this.deadLetterQueue.length };
  }
}

// ===== Topic matching =====
export function matchTopic(pattern, topic) {
  const patternParts = pattern.split('.');
  const topicParts = topic.split('.');
  
  let pi = 0, ti = 0;
  while (pi < patternParts.length && ti < topicParts.length) {
    if (patternParts[pi] === '#') return true; // matches everything after
    if (patternParts[pi] === '*') { pi++; ti++; continue; }
    if (patternParts[pi] !== topicParts[ti]) return false;
    pi++; ti++;
  }
  
  return (pi === patternParts.length && ti === topicParts.length) ||
    (pi < patternParts.length && patternParts[pi] === '#');
}
