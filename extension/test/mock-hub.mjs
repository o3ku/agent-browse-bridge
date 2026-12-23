#!/usr/bin/env node
// Mock hub + protocol consistency tests (issue #4 stage 1+2).
//
// The extension core (src/connection.js, src/tabs.js) is transport- and
// chrome-agnostic, so this file drives it under node with:
//   - MockHub: a protocol-faithful hub (hello/welcome, token binding,
//     same-token supersede 4001, duplicate_browser, ping, request
//     correlation) over a fake socket pair — no real WebSocket needed.
//   - FakeTimers: manual clock for backoff/watchdog/throttle assertions.
//   - FakeAdapter: in-memory chrome.tabs/scripting/storage.session.
//
// Run: node extension/test/mock-hub.mjs   (exit 1 on any failure)

import assert from 'node:assert/strict';
import { HubConnection } from '../src/connection.js';
import { TabManager, serializeEvalResult } from '../src/tabs.js';
import { backoffMs, parsePairLink, validBrowserId } from '../src/protocol.js';

const flush = async () => {
  for (let i = 0; i < 10; i += 1) await new Promise((r) => setImmediate(r));
};

class FakeTimers {
  constructor() {
    this.now = 0;
    this.seq = 0;
    this.pending = new Map();
  }
  setTimeout = (fn, ms) => {
    const id = ++this.seq;
    this.pending.set(id, { fn, at: this.now + ms });
    return id;
  };
  clearTimeout = (id) => this.pending.delete(id);
  async advance(ms) {
    const target = this.now + ms;
    for (;;) {
      const due = [...this.pending.entries()]
        .filter(([, t]) => t.at <= target)
        .sort((a, b) => a[1].at - b[1].at)[0];
      if (!due) break;
      this.now = due[1].at;
      this.pending.delete(due[0]);
      due[1].fn();
      await flush();
    }
    this.now = target;
    await flush();
  }
}

class FakeClientSocket {
  constructor(hub, url) {
    this.hub = hub;
    this.url = url;
    this.closed = false;
  }
  send(text) {
    if (this.closed) throw new Error('socket closed');
    queueMicrotask(() => this.hub.receive(this, text));
  }
  close(code = 1000, reason = '') {
    if (this.closed) return;
    this.closed = true;
    this.hub.unregister(this);
    queueMicrotask(() => this.onclose?.({ code, reason }));
  }
  deliver(text) {
    if (this.closed) return;
    queueMicrotask(() => this.onmessage?.({ data: text }));
  }
  serverClose(code, reason = '') {
    if (this.closed) return;
    this.closed = true;
    this.hub.unregister(this);
    queueMicrotask(() => this.onclose?.({ code, reason }));
  }
}

class MockHub {
  // tokens: { [token]: browserId | null } — null binds on first hello (§2.5)
  constructor({ tokens, pingIntervalMs = 20_000, sites = ['muse', 'hark'] }) {
    this.tokens = new Map(Object.entries(tokens));
    this.pingIntervalMs = pingIntervalMs;
    this.sites = sites;
    this.connections = new Map(); // browserId -> {socket, token}
    this.events = [];
    this.pending = new Map(); // id -> {resolve, reject}
    this.seq = 0;
    this.connectCount = 0;
  }

  createSocket = (url) => {
    const socket = new FakeClientSocket(this, url);
    this.connectCount += 1;
    queueMicrotask(() => socket.onopen?.());
    return socket;
  };

  unregister(socket) {
    for (const [browserId, conn] of this.connections) {
      if (conn.socket === socket) this.connections.delete(browserId);
    }
  }

  receive(socket, text) {
    const frame = JSON.parse(text);
    if (frame.method === 'hello') return this.onHello(socket, frame);
    if (frame.event) {
      this.events.push(frame);
      return;
    }
    if (frame.id && frame.ok !== undefined) {
      const pending = this.pending.get(frame.id);
      if (pending) {
        this.pending.delete(frame.id);
        if (frame.ok) pending.resolve(frame.result);
        else pending.reject(Object.assign(new Error(frame.error.message), { code: frame.error.code }));
      }
    }
  }

  onHello(socket, frame) {
    const { browserId, token, protoVersion } = frame.params;
    const refuse = (code, message) => {
      socket.deliver(JSON.stringify({ id: frame.id, ok: false, error: { code, message } }));
      queueMicrotask(() => socket.serverClose(1000, code));
    };
    if (!this.tokens.has(token)) return refuse('unauthorized', 'bad token');
    const bound = this.tokens.get(token);
    if (bound && bound !== browserId) return refuse('unauthorized', 'token bound to another browserId');
    if (protoVersion !== 1) return refuse('proto_mismatch', 'hub speaks proto 1');
    const existing = this.connections.get(browserId);
    if (existing && existing.socket !== socket) {
      if (existing.token !== token) return refuse('duplicate_browser', 'browserId already connected');
      existing.socket.serverClose(4001, 'superseded'); // same token replaces (§2.6)
    }
    this.tokens.set(token, browserId);
    this.connections.set(browserId, { socket, token });
    socket.deliver(JSON.stringify({
      id: frame.id,
      ok: true,
      result: {
        hubVersion: '0.3.66',
        protoVersion: 1,
        pingIntervalMs: this.pingIntervalMs,
        sites: this.sites,
        claims: [],
        policy: { debuggerIdleDetachMs: 8000, heartbeatMs: 60000 },
      },
    }));
  }

  request(browserId, method, params = {}) {
    const conn = this.connections.get(browserId);
    assert.ok(conn, `no connection for ${browserId}`);
    const id = `h-${++this.seq}`;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      conn.socket.deliver(JSON.stringify({ id, method, params }));
    });
  }

  sendRaw(browserId, text) {
    this.connections.get(browserId).socket.deliver(text);
  }

  ping(browserId) {
    this.connections.get(browserId).socket.deliver(JSON.stringify({ event: 'ping', params: {} }));
  }

  drop(browserId) {
    this.connections.get(browserId)?.socket.serverClose(1006, 'dropped');
  }

  eventsNamed(name) {
    return this.events.filter((e) => e.event === name);
  }
}

class FakeAdapter {
  constructor(tabs = []) {
    this.tabs = new Map(tabs.map((t) => [t.id, { title: '', active: false, lastAccessed: 0, windowId: 1, ...t }]));
    this.nextId = Math.max(0, ...this.tabs.keys()) + 1;
    this.session = {};
    this.updateCalls = [];
    this.evalImpl = async (tabId, expression) => {
      if (expression === 'undefined') return undefined;
      if (expression === 'boom') throw new Error('ReferenceError: boom');
      return { tabId, expression };
    };
  }
  async listTabs() { return [...this.tabs.values()]; }
  async getTab(id) { return this.tabs.get(id) || null; }
  async createTab({ url, active }) {
    const tab = { id: this.nextId++, url, title: '', active, lastAccessed: 0, windowId: 1 };
    this.tabs.set(tab.id, tab);
    return tab;
  }
  async updateTab(id, props) {
    this.updateCalls.push([id, props]);
    const tab = this.tabs.get(id);
    if (!tab) throw new Error('no tab');
    Object.assign(tab, props);
    if (props.url && this.navWaiters?.has(id)) {
      this.navWaiters.get(id)(props.url);
      this.navWaiters.delete(id);
    }
    return tab;
  }
  async removeTab(id) {
    if (!this.tabs.delete(id)) throw new Error('no tab');
  }
  async reloadTab(id) {
    if (this.navWaiters?.has(id)) {
      this.navWaiters.get(id)(this.tabs.get(id)?.url || null);
      this.navWaiters.delete(id);
    }
  }
  async restoreWindow() {}
  async executeScript(tabId, expression) { return this.evalImpl(tabId, expression); }
  waitNavigation(tabId) {
    this.navWaiters = this.navWaiters || new Map();
    return new Promise((resolve) => this.navWaiters.set(tabId, resolve));
  }
  async sessionGet(key) { return this.session[key]; }
  async sessionSet(key, value) { this.session[key] = value; }
}

function makeExtension({ hub, adapter, config, timers }) {
  const tabs = new TabManager(adapter, {
    sendEvent: (event, params) => connection.sendEvent(event, params),
    timers,
  });
  const connection = new HubConnection({
    getConfig: async () => config,
    createSocket: hub.createSocket,
    handlers: tabs.handlers(),
    timers,
    random: () => 0.5, // jitter factor exactly 1.0
    onConnected: () => { tabs.sendTabs(true); },
  });
  return { tabs, connection };
}

let passed = 0;
async function test(name, fn) {
  await fn();
  passed += 1;
  console.log(`ok ${passed} - ${name}`);
}

await test('pure helpers: pair link, browserId, backoff, eval serialization', async () => {
  const key = 'a'.repeat(64);
  assert.deepEqual(parsePairLink(`http://127.0.0.1:3220/#pair=${key}`), {
    hubUrl: 'ws://127.0.0.1:3220/api/ext',
    token: key,
  });
  assert.equal(parsePairLink(`http://127.0.0.1:4000/#pair=${key}`).hubUrl, 'ws://127.0.0.1:4000/api/ext');
  assert.throws(() => parsePairLink('http://127.0.0.1:3220/'), /pair/);
  assert.ok(validBrowserId('vivaldi-dell'));
  assert.ok(!validBrowserId('bad id!'));
  assert.equal(backoffMs(0, () => 0.5), 1000);
  assert.equal(backoffMs(3, () => 0.5), 8000);
  assert.equal(backoffMs(9, () => 0.5), 10_000);
  assert.equal(serializeEvalResult(undefined), null);
  assert.deepEqual(serializeEvalResult({ a: [1, undefined, NaN] }), { a: [1, null, null] });
  assert.throws(() => serializeEvalResult(() => {}), /not cloneable/);
  const circular = {};
  circular.self = circular;
  assert.throws(() => serializeEvalResult(circular), /not cloneable/);
});

await test('hello/welcome, tabs after connect, claim, eval, navigate, status', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null } });
  const adapter = new FakeAdapter([
    { id: 11, url: 'https://muse.ai/thread/1', title: 'Muse', lastAccessed: 5 },
    { id: 12, url: 'https://example.com/', title: 'Other' },
  ]);
  const { connection } = makeExtension({
    hub, adapter, timers,
    config: { hubUrl: 'ws://127.0.0.1:3220/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected();
  await flush();
  assert.equal(connection.state, 'connected');
  const tabsEvents = hub.eventsNamed('tabs');
  assert.equal(tabsEvents.length, 1);
  assert.deepEqual(tabsEvents[0].params.tabs.map((t) => t.tabId), [11]); // example.com filtered
  assert.equal(tabsEvents[0].params.tabs[0].marked, false);

  assert.deepEqual(await hub.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 11 }), { site: 'muse', tabId: 11 });
  // Idempotent re-claim: no extra autoDiscardable flap.
  const updatesBefore = adapter.updateCalls.length;
  await hub.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 11 });
  assert.equal(adapter.updateCalls.length, updatesBefore);
  assert.equal(adapter.session.abTabs['11'].site, 'muse');

  assert.deepEqual(
    await hub.request('vivaldi-dell', 'eval', { site: 'muse', expression: '1+1' }),
    { value: { tabId: 11, expression: '1+1' } },
  );
  assert.deepEqual(
    await hub.request('vivaldi-dell', 'eval', { site: 'muse', expression: 'undefined' }),
    { value: null },
  );
  await assert.rejects(
    hub.request('vivaldi-dell', 'eval', { site: 'muse', expression: 'boom' }),
    (e) => e.code === 'eval_error',
  );
  await assert.rejects(
    hub.request('vivaldi-dell', 'eval', { site: 'hark', expression: '1' }),
    (e) => e.code === 'not_claimed',
  );
  assert.deepEqual(
    await hub.request('vivaldi-dell', 'navigate', { site: 'muse', url: 'https://muse.ai/thread/2' }),
    { url: 'https://muse.ai/thread/2' },
  );
  const status = await hub.request('vivaldi-dell', 'status');
  assert.deepEqual(status.attachedSites, []);
  assert.equal(status.tabs.length, 1);

  // Stage 3 + unknown methods: unknown_method, connection stays up.
  await assert.rejects(hub.request('vivaldi-dell', 'snapshot', { site: 'muse' }), (e) => e.code === 'unknown_method');
  await assert.rejects(hub.request('vivaldi-dell', 'nope'), (e) => e.code === 'unknown_method');
  assert.equal(connection.state, 'connected');
  connection.stop();
});

await test('oversized inbound frame -> too_large, no disconnect', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['b'.repeat(64)]: null } });
  const { connection } = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'b'.repeat(64), browserId: 'edge-dell' },
  });
  await connection.ensureConnected();
  await flush();
  const big = JSON.stringify({ id: 'h-big', method: 'eval', params: { site: 'muse', expression: 'x'.repeat(1024 * 1024) } });
  const reply = new Promise((resolve) => {
    hub.pending.set('h-big', { resolve, reject: resolve });
  });
  hub.sendRaw('edge-dell', big);
  const err = await reply;
  assert.equal(err.code, 'too_large');
  assert.equal(connection.state, 'connected');
  connection.stop();
});

await test('ping/pong and watchdog reconnect', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['c'.repeat(64)]: null }, pingIntervalMs: 1000 });
  const { connection } = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'c'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected();
  await flush();
  hub.ping('vivaldi-dell');
  await flush();
  assert.equal(hub.eventsNamed('pong').length, 1);
  await timers.advance(2999);
  assert.equal(connection.state, 'connected');
  await timers.advance(1); // 3x ping interval without ping -> close
  assert.equal(connection.state, 'waiting');
  await timers.advance(1000); // backoff attempt 0
  await flush();
  assert.equal(connection.state, 'connected');
  assert.equal(hub.connectCount, 2);
  connection.stop();
});

await test('drop -> exponential backoff reconnect', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['d'.repeat(64)]: null } });
  const { connection } = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'd'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected();
  await flush();
  hub.drop('vivaldi-dell');
  await flush();
  assert.equal(connection.state, 'waiting');
  await timers.advance(999);
  assert.equal(hub.connectCount, 1);
  await timers.advance(1);
  await flush();
  assert.equal(connection.state, 'connected');
  assert.equal(hub.connectCount, 2);
  connection.stop();
});

await test('unauthorized -> slow retry only', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['e'.repeat(64)]: null } });
  const { connection } = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'f'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected();
  await flush();
  assert.equal(connection.state, 'unauthorized');
  await timers.advance(10_000);
  assert.equal(hub.connectCount, 1);
  await timers.advance(50_000);
  await flush();
  assert.equal(hub.connectCount, 2);
  assert.equal(connection.state, 'unauthorized');
  connection.stop();
});

await test('same token supersedes (4001), different token duplicate_browser', async () => {
  const timers = new FakeTimers();
  const token = 'a'.repeat(64);
  const hub = new MockHub({ tokens: { [token]: null, ['b'.repeat(64)]: null }, pingIntervalMs: 3_600_000 });
  const config = { hubUrl: 'ws://x/api/ext', token, browserId: 'vivaldi-dell' };
  const first = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await first.connection.ensureConnected();
  await flush();
  assert.equal(first.connection.state, 'connected');

  const second = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await second.connection.ensureConnected();
  await flush();
  assert.equal(second.connection.state, 'connected');
  assert.equal(first.connection.state, 'superseded');
  const count = hub.connectCount;
  await timers.advance(120_000); // superseded side must not fight back
  assert.equal(hub.connectCount, count);

  const impostor = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { ...config, token: 'b'.repeat(64) },
  });
  await impostor.connection.ensureConnected();
  await flush();
  assert.equal(impostor.connection.state, 'waiting'); // duplicate_browser -> slow retry
  assert.equal(second.connection.state, 'connected');
  first.connection.stop();
  second.connection.stop();
  impostor.connection.stop();
});

await test('tab manager: open/prune/close_tab guard rails', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 21, url: 'https://muse.ai/thread/old', lastAccessed: 1 },
    { id: 22, url: 'https://muse.ai/thread/user', lastAccessed: 9 },
    { id: 23, url: 'https://example.com/' },
  ]);
  const events = [];
  const tabs = new TabManager(adapter, {
    sendEvent: (event, params) => { events.push({ event, params }); return true; },
    timers,
  });
  await tabs.claim({ site: 'muse', tabId: 21 });
  // A marked-but-unclaimed leftover is pruned; the user's unmarked page is not.
  adapter.session.abTabs['99'] = { site: 'muse', url: 'https://muse.ai/thread/gone' };
  const leftover = await adapter.createTab({ url: 'https://muse.ai/thread/leftover', active: false });
  await tabs.mark(leftover.id, 'muse', leftover.url);
  assert.deepEqual(await tabs.prune({ site: 'muse' }), { closed: 1 });
  assert.ok(await adapter.getTab(22), 'unmarked user tab untouched');
  assert.ok(await adapter.getTab(21), 'claim tab untouched');

  await assert.rejects(tabs.closeTab({ tabId: 23 }), (e) => e.code === 'invalid_params');
  assert.deepEqual(await tabs.closeTab({ tabId: 12345 }), {}); // idempotent

  // open reuses exact-URL candidate, fresh replaces the claim page.
  assert.deepEqual(await tabs.open({ site: 'hark', url: 'https://hark.com/chat' }), { tabId: 25 });
  const fresh = await tabs.open({ site: 'muse', url: 'https://muse.ai/', fresh: true });
  assert.notEqual(fresh.tabId, 21);
  assert.equal(await adapter.getTab(21), null);

  // tabs event throttle + dedupe.
  events.length = 0;
  tabs.scheduleTabs();
  tabs.scheduleTabs();
  await timers.advance(500);
  assert.equal(events.filter((e) => e.event === 'tabs').length, 1);
  tabs.scheduleTabs();
  await timers.advance(500);
  assert.equal(events.filter((e) => e.event === 'tabs').length, 1, 'identical content not resent');
});

console.log(`mock-hub: ${passed} test groups passed`);
