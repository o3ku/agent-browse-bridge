#!/usr/bin/env node
// Mock hub + protocol consistency tests (issue #4 stages 1-4).
//
// The extension core (src/connection.js, src/tabs.js) is transport- and
// chrome-agnostic, so this file drives it under node with:
//   - MockHub: a protocol-faithful hub (hello/welcome, token binding,
//     same-token supersede 4001, duplicate_browser, ping, request
//     correlation) over a fake socket pair — no real WebSocket needed.
//   - FakeTimers: manual clock for backoff/watchdog/throttle assertions.
//   - FakeAdapter: in-memory chrome.tabs/scripting/storage.session plus a
//     fake chrome.debugger CDP surface for the stage 3 primitives.
//
// Run: node extension/test/mock-hub.mjs   (exit 1 on any failure)

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import { HubConnection } from '../src/connection.js';
import { TabManager, classifyEvalFailure, isReadOnlyEval, serializeEvalResult } from '../src/tabs.js';
import { createChromeAdapter } from '../src/chrome-adapter.js';
import { METHOD_TIMEOUTS_MS, PROTO_VERSION, backoffMs, detectBrowserKind, addressOfHubUrl, hubUrlFromAddress, hubUrlFromHostPort, pairingKeyOfHubUrl, parseHubUrl, validBrowserId } from '../src/protocol.js';
import { KEEP_PERMANENT_MS, RUNTIME_RECOVERY_REASON, axOutline, classifyAttachFailure, clickPointOnScreen, keySpec } from '../src/debugger.js';
import { DEBUGGER_PAUSED_CODE } from '../src/protocol.js';
import { LogBook, redactSecrets } from '../src/logbook.js';

const flush = async () => {
  for (let i = 0; i < 10; i += 1) await new Promise((r) => setImmediate(r));
};

// Observer inject/stop run in the background of claim/open/release
// (PR #8 review): assertions on inject/stop calls await the per-tab
// queue tails first.
const observerIdle = async (tabs) => {
  await Promise.all([...tabs.observerQueues.values()]);
  await flush();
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
  setInterval = (fn, ms) => {
    const id = ++this.seq;
    const tick = () => {
      fn();
      // advance() already removed this entry; reschedule unless the
      // callback cleared the interval (tracked via cleared set).
      if (!this.cleared?.has(id)) this.pending.set(id, { fn: tick, at: this.now + ms });
    };
    this.pending.set(id, { fn: tick, at: this.now + ms });
    return id;
  };
  clearInterval = (id) => { (this.cleared ??= new Set()).add(id); this.pending.delete(id); };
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
  constructor({ tokens, pingIntervalMs = 5_000, sites = ['muse', 'hark'], expectedProto = PROTO_VERSION, welcomeProtoVersion = PROTO_VERSION, holdHello = false, policy = { debuggerIdleDetachMs: 8000, heartbeatMs: 60000 } }) {
    this.tokens = new Map(Object.entries(tokens));
    this.pingIntervalMs = pingIntervalMs;
    this.sites = sites;
    this.expectedProto = expectedProto;
    this.welcomeProtoVersion = welcomeProtoVersion;
    this.holdHello = holdHello;
    this.policy = policy;
    this.heldSockets = [];
    this.connections = new Map(); // browserId -> {socket, token}
    this.events = [];
    this.pending = new Map(); // id -> {resolve, reject}
    this.pendingPairs = []; // {socket, requestId, browserKind, extVersion}
    this.hellos = []; // {browserId, token, url} every hello seen (address-change leak check)
    this.pairSeq = 0;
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
    if (frame.method === 'pair_request') return this.onPairRequest(socket, frame);
    if (frame.event) {
      this.events.push(frame);
      // pair_ack (§2.1): the token is persisted extension-side; only now
      // does the hub close the pairing connection (4006).
      if (frame.event === 'pair_ack') queueMicrotask(() => socket.serverClose(4006, 'paired'));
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
    this.hellos.push({ browserId, token, url: socket.url });
    const refuse = (code, message) => {
      socket.deliver(JSON.stringify({ id: frame.id, ok: false, error: { code, message } }));
      queueMicrotask(() => socket.serverClose(1000, code));
    };
    if (!this.tokens.has(token)) return refuse('unauthorized', 'bad token');
    const bound = this.tokens.get(token);
    if (bound && bound !== browserId) return refuse('unauthorized', 'token bound to another browserId');
    if (protoVersion !== this.expectedProto) return refuse('proto_mismatch', `hub speaks proto ${this.expectedProto}`);
    if (this.holdHello) { this.heldSockets.push(socket); return; }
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
        protoVersion: this.welcomeProtoVersion,
        pingIntervalMs: this.pingIntervalMs,
        browserId: this.welcomeBrowserId || browserId,
        sites: this.sites,
        claims: [],
        policy: this.policy,
      },
    }));
  }

  // Auto-pairing (§2.1): ack as pending, decide later like the console does.
  onPairRequest(socket, frame) {
    const { browserKind, extVersion, protoVersion, requestId } = frame.params;
    if (protoVersion !== this.expectedProto) {
      socket.deliver(JSON.stringify({ id: frame.id, ok: false, error: { code: 'proto_mismatch', message: 'hub speaks another proto' } }));
      queueMicrotask(() => socket.serverClose(1000, 'proto_mismatch'));
      return;
    }
    const suggestedName = `${browserKind}-testhost`;
    this.pendingPairs.push({ socket, requestId, browserKind, extVersion, suggestedName });
    socket.deliver(JSON.stringify({
      id: frame.id, ok: true,
      result: { pending: true, requestId, suggestedName, expiresInMs: 600_000 },
    }));
  }

  approvePair(name) {
    const p = this.pendingPairs.shift();
    assert.ok(p, 'no pending pair to approve');
    const browserId = name || p.suggestedName;
    const token = `pair-token-${++this.pairSeq}`.padEnd(64, 'x');
    this.tokens.set(token, browserId);
    p.socket.deliver(JSON.stringify({ event: 'pair_result', params: { requestId: p.requestId, token, browserId } }));
    // No close yet: the hub waits for pair_ack after the extension persists.
    return { token, browserId };
  }

  rejectPair(reason = 'rejected') {
    const p = this.pendingPairs.shift();
    assert.ok(p, 'no pending pair to reject');
    p.socket.deliver(JSON.stringify({ event: 'pair_rejected', params: { requestId: p.requestId, reason } }));
    queueMicrotask(() => p.socket.serverClose(4007, 'pair rejected'));
  }

  request(browserId, method, params = {}, deadlineMs) {
    const conn = this.connections.get(browserId);
    assert.ok(conn, `no connection for ${browserId}`);
    const id = `h-${++this.seq}`;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      conn.socket.deliver(JSON.stringify({ id, method, params, ...(deadlineMs ? { deadlineMs } : {}) }));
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
    // Page-event observer injection (stage 4).
    this.injectCalls = []; // tabIds, in order
    this.injectProbeFlags = []; // probe option per inject, in order
    this.stopProbeCalls = [];
    this.stopCalls = [];
    this.stopGenerations = [];
    this.observerOps = []; // ['inject'|'stop', tabId] start order
    this.injectGenerations = [];
    this.injectError = null;
    this.injectGate = null; // optional promise gating inject IPC
    this.stopGate = null; // optional promise gating stop IPC
    // Fake chrome.debugger state (stage 3).
    this.dbgAttached = new Set();
    this.dbgCalls = []; // [method, params]
    this.dbgAttachError = null;
    this.dbgAttachGate = null; // optional promise gating attach IPC
    this.dbgDetachGate = null; // optional promise gating detach IPC
    this.dbgExtraTargets = []; // extra getTargets() entries (reconcile)
    this.dbgErrors = new Map(); // method -> Error (unsupported CDP etc.)
    this.dbgHooks = new Map(); // method -> fn(params), run inside debuggerSend (mid-operation navigation, P0-6)
    this.evalCalls = []; // [tabId, expression]
    this.selectAllCalls = [];
    this.axNodes = defaultAxNodes();
    this.axGate = null; // optional promise gating getFullAXTree
    this.selectors = new Map([
      ['body', { nodeId: 2, backend: 20 }],
      ['#composer', { nodeId: 901, backend: 9010 }],
      ['#sidebar', { nodeId: 30, backend: 30 }],
      ['input[type=file]', { nodeId: 900, backend: 9000 }],
    ]);
    this.boxQuads = new Map(); // backend -> quad | 'hidden' | Error
    this.clickProbe = 'ok'; // ok | hidden | disabled | covered
    this.fillProbeState = { editable: true, readOnly: false, disabled: false, visible: true };
    this.focusedBackend = null;
    this.focusFails = false;
    this.mouseError = null;
    this.mouseErrorOn = null; // only fail this dispatchMouseEvent type
    this.domClickResult = 'ok'; // ok | hidden | disabled (DOM_CLICK verdict)
    this.domClicks = [];
    this.viewport = { w: 1280, h: 800 };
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
  async injectObserver(tabId, generation, opts = {}) {
    this.injectCalls.push(tabId);
    this.injectProbeFlags.push(!!opts.probe);
    this.observerOps.push(['inject', tabId]);
    this.injectGenerations.push(generation);
    if (this.injectGate) await this.injectGate;
    if (this.injectError) throw this.injectError;
  }
  async stopObserver(tabId, generation) {
    this.stopCalls.push(tabId);
    this.stopGenerations.push(generation);
    this.observerOps.push(['stop', tabId]);
    if (this.stopGate) await this.stopGate;
    if (this.stopError) throw this.stopError;
  }
  async stopProbe(tabId) {
    this.stopProbeCalls.push(tabId);
  }
  async executeScript(tabId, expression) {
    this.evalCalls.push([tabId, expression]);
    return { value: await this.evalImpl(tabId, expression), via: this.evalVia || 'direct' };
  }
  onNavigate(tabId, cb) {
    this.navListeners = this.navListeners || new Map();
    if (!this.navListeners.has(tabId)) this.navListeners.set(tabId, new Set());
    this.navListeners.get(tabId).add(cb);
    return () => this.navListeners.get(tabId)?.delete(cb);
  }
  fireNavigate(tabId, url) {
    for (const cb of this.navListeners?.get(tabId) || []) cb(url);
  }
  waitNavigation(tabId, timeoutMs) {
    this.navWaiters = this.navWaiters || new Map();
    if (this.navNeverCommits) {
      // Soft timeout path (§4): no commit ever arrives.
      return new Promise((resolve) => this.timers.setTimeout(() => resolve(null), timeoutMs));
    }
    return new Promise((resolve) => this.navWaiters.set(tabId, resolve));
  }
  async debuggerAttach(tabId) {
    this.dbgCalls.push(['attach', { tabId }]);
    if (this.dbgAttachGate) await this.dbgAttachGate;
    if (this.dbgAttachError) throw this.dbgAttachError;
    this.dbgAttached.add(tabId);
  }
  async debuggerDetach(tabId) {
    this.dbgCalls.push(['detach', { tabId }]);
    if (this.dbgDetachGate) await this.dbgDetachGate;
    this.dbgAttached.delete(tabId);
  }
  async debuggerGetTargets() {
    return [
      ...[...this.dbgAttached].map((tabId) => ({
        tabId, attached: true, url: this.tabs.get(tabId)?.url || '',
      })),
      ...this.dbgExtraTargets,
    ];
  }
  async debuggerSend(tabId, method, params = {}) {
    this.dbgCalls.push([method, params]);
    const hook = this.dbgHooks.get(method);
    if (hook) await hook(params);
    if (this.dbgErrors.has(method)) throw this.dbgErrors.get(method);
    switch (method) {
      case 'DOM.enable':
      case 'Accessibility.enable':
      case 'Page.enable':
      case 'DOM.scrollIntoViewIfNeeded':
      case 'Runtime.releaseObject':
      case 'Input.insertText':
      case 'Input.dispatchKeyEvent':
      case 'DOM.setFileInputFiles':
      case 'Page.setWebLifecycleState':
      case 'Emulation.setFocusEmulationEnabled':
        return {};
      case 'Accessibility.getFullAXTree':
        if (this.axGate) await this.axGate;
        return { nodes: this.axNodes };
      case 'DOM.getDocument':
        return { root: { nodeId: 1 } };
      case 'DOM.querySelector': {
        if (params.selector.includes('>>>')) throw new Error('DOM Error while querying');
        return { nodeId: this.selectors.get(params.selector)?.nodeId || 0 };
      }
      case 'DOM.describeNode': {
        const hit = [...this.selectors.values()].find((v) => v.nodeId === params.nodeId);
        return { node: { backendNodeId: hit?.backend || 0 } };
      }
      case 'DOM.getBoxModel': {
        const quad = this.boxQuads.get(params.backendNodeId);
        if (quad instanceof Error) throw quad;
        if (quad === 'hidden') throw new Error('Could not compute box model.');
        return { model: { content: quad || [60, 40, 160, 40, 160, 80, 60, 80] } };
      }
      case 'Page.getLayoutMetrics':
        if (!this.dbgAttached.has(tabId)) throw new Error('debugger not attached');
        return { cssVisualViewport: { clientWidth: this.viewport.w, clientHeight: this.viewport.h } };
      case 'DOM.resolveNode':
        return { object: { objectId: `obj-${params.backendNodeId}` } };
      case 'Runtime.callFunctionOn': {
        const backend = Number(String(params.objectId).replace('obj-', ''));
        const fn = params.functionDeclaration;
        if (fn.includes('elementFromPoint')) return { result: { value: this.clickProbe } };
        if (fn.includes('isContentEditable')) {
          return { result: { value: { ...this.fillProbeState, focused: this.focusedBackend === backend } } };
        }
        if (fn.includes('this.select')) {
          this.selectAllCalls.push(backend);
          return { result: { value: true } };
        }
        if (fn.includes('__abDomClick')) {
          if (this.domClickResult === 'ok') this.domClicks.push(backend);
          return { result: { value: this.domClickResult } };
        }
        if (fn.includes('this.click()')) {
          this.domClicks.push(backend);
          return { result: { value: true } };
        }
        return { result: { value: null } };
      }
      case 'DOM.focus':
        if (!this.focusFails) this.focusedBackend = params.backendNodeId;
        return {};
      case 'Input.dispatchMouseEvent':
        if (this.mouseError && (!this.mouseErrorOn || this.mouseErrorOn === params.type)) {
          throw this.mouseError;
        }
        return {};
      default:
        throw new Error(`fake debugger: unhandled ${method}`);
    }
  }
  dbg(method) {
    return this.dbgCalls.filter(([m]) => m === method).map(([, params]) => params);
  }
  async sessionGet(key) { return this.session[key]; }
  async sessionSet(key, value) { this.session[key] = value; }
}

function defaultAxNodes() {
  return [
    { nodeId: '1', ignored: false, role: { value: 'WebArea' }, name: { value: 'muse' }, backendDOMNodeId: 10, childIds: ['2', '3', '6', '8'] },
    { nodeId: '2', ignored: false, role: { value: 'heading' }, name: { value: 'Welcome' }, backendDOMNodeId: 11, childIds: [], properties: [{ name: 'level', value: { value: 1 } }] },
    { nodeId: '3', ignored: true, role: { value: 'generic' }, name: { value: '' }, childIds: ['4', '5'] },
    { nodeId: '4', ignored: false, role: { value: 'button' }, name: { value: 'Projects' }, backendDOMNodeId: 12, childIds: [] },
    { nodeId: '5', ignored: false, role: { value: 'textbox' }, name: { value: 'Message' }, backendDOMNodeId: 13, childIds: [] },
    { nodeId: '6', ignored: false, role: { value: 'button' }, name: { value: 'Send' }, backendDOMNodeId: 14, childIds: [], properties: [{ name: 'disabled', value: { value: true } }] },
    { nodeId: '8', ignored: false, role: { value: 'region' }, name: { value: 'Sidebar' }, backendDOMNodeId: 30, childIds: ['9'] },
    { nodeId: '9', ignored: false, role: { value: 'button' }, name: { value: 'New chat' }, backendDOMNodeId: 31, childIds: [] },
  ];
}

function makeExtension({ hub, adapter, config, timers, now, logs, logEvents, retryStore = {} }) {
  // A config with a token simulates a completed pairing, which stores
  // pairedHost (§10); pass pairedHost: null explicitly for the legacy case.
  if (config.token && config.pairedHost === undefined) config.pairedHost = pairingKeyOfHubUrl(config.hubUrl);
  const tabs = new TabManager(adapter, {
    sendEvent: (event, params) => connection.sendEvent(event, params),
    timers,
    now: now || (() => timers.now),
    log: (m) => logs?.push(m),
    logEvent: logEvents ? (level, category, m) => logEvents.push({ level, category, message: m }) : undefined,
  });
  const connection = new HubConnection({
    getConfig: async () => config,
    savePairing: async ({ token, browserId, hubUrl, pairedHost }) => {
      config.token = token;
      config.browserId = browserId;
      if (hubUrl) config.hubUrl = hubUrl;
      config.pairedHost = pairedHost;
    },
    saveBrowserId: async (browserId) => { config.browserId = browserId; },
    clearPairing: async () => {
      config.token = null;
      config.browserId = null;
      config.pairedHost = null;
      config.pairRequested = false;
    },
    // Persisted retry wait: per-extension store by default (separate
    // browsers have separate storage); pass a shared retryStore to
    // simulate an SW recycle of the same browser.
    loadRetryState: async () => retryStore.state || null,
    saveRetryState: async (state) => { retryStore.state = state; },
    onDisconnected: () => { tabs.abortAllUploads().catch(() => {}); tabs.hubDisconnected(); },
    randomId: () => 'req-test-1',
    createSocket: hub.createSocket,
    handlers: tabs.handlers(),
    timers,
    random: () => 0.5, // jitter factor exactly 1.0
    now: now || (() => timers.now),
    log: (m) => logs?.push(m),
    logEvent: logEvents ? (level, category, m) => logEvents.push({ level, category, message: m }) : undefined,
    onConnected: (welcome) => { tabs.setPolicy(welcome?.policy); tabs.sendTabs(true); },
  });
  return { tabs, connection, retryStore };
}

let passed = 0;
async function test(name, fn) {
  await fn();
  passed += 1;
  console.log(`ok ${passed} - ${name}`);
}

await test('pure helpers: hub address, browser kind, browserId, backoff, eval serialization', async () => {
  assert.equal(hubUrlFromHostPort('127.0.0.1', 3220), 'ws://127.0.0.1:3220/api/ext');
  assert.equal(hubUrlFromHostPort('192.168.1.5', '4000'), 'ws://192.168.1.5:4000/api/ext');
  assert.equal(hubUrlFromHostPort('[::1]', 3220), 'ws://[::1]:3220/api/ext');
  assert.throws(() => hubUrlFromHostPort('evil.example/x', 3220), /IP/);
  assert.throws(() => hubUrlFromHostPort('127.0.0.1', 0), /端口/);
  assert.throws(() => hubUrlFromHostPort('127.0.0.1', 70000), /端口/);
  assert.deepEqual(parseHubUrl('ws://127.0.0.1:3220/api/ext'), { host: '127.0.0.1', port: 3220 });
  assert.deepEqual(parseHubUrl(undefined), { host: '127.0.0.1', port: 3220 });
  // Single hub address field (April 2026-12-25).
  assert.equal(hubUrlFromAddress('127.0.0.1:3220'), 'ws://127.0.0.1:3220/api/ext');
  assert.equal(hubUrlFromAddress('192.168.1.5'), 'ws://192.168.1.5:3220/api/ext');
  assert.equal(hubUrlFromAddress('ws://192.168.1.5:4000/api/ext'), 'ws://192.168.1.5:4000/api/ext');
  assert.equal(hubUrlFromAddress('[::1]:3220'), 'ws://[::1]:3220/api/ext');
  assert.throws(() => hubUrlFromAddress(''), /地址/);
  assert.throws(() => hubUrlFromAddress('evil.example:99999'), /端口/);
  assert.equal(addressOfHubUrl('ws://192.168.1.5:4000/api/ext'), '192.168.1.5:4000');
  assert.equal(addressOfHubUrl(undefined), '127.0.0.1:3220');
  // Issue #13 item 5: full URLs keep scheme + port semantics.
  assert.equal(hubUrlFromAddress('wss://hub.example:3220/api/ext'), 'wss://hub.example:3220/api/ext',
    'wss never downgrades to ws');
  assert.equal(hubUrlFromAddress('wss://hub.example/api/ext'), 'wss://hub.example/api/ext',
    'port-less wss keeps 443 semantics, not 3220');
  assert.equal(hubUrlFromAddress('ws://hub.example/api/ext'), 'ws://hub.example/api/ext',
    'port-less ws keeps 80 semantics, not 3220');
  assert.equal(hubUrlFromAddress('ws://hub.example:80/api/ext'), 'ws://hub.example/api/ext',
    'explicit ws default port preserved (normalized port-less)');
  assert.equal(hubUrlFromAddress('wss://hub.example:443/api/ext'), 'wss://hub.example/api/ext',
    'explicit wss default port preserved (normalized port-less)');
  assert.equal(hubUrlFromAddress('ws://[::1]:3220/api/ext'), 'ws://[::1]:3220/api/ext',
    'full IPv6 URL: no double brackets');
  assert.equal(hubUrlFromAddress('wss://[::1]/api/ext'), 'wss://[::1]/api/ext');
  assert.equal(hubUrlFromAddress('[::1]'), 'ws://[::1]:3220/api/ext', 'bare IPv6 defaults ws+3220');
  assert.equal(hubUrlFromAddress('hub.example'), 'ws://hub.example:3220/api/ext', 'bare host defaults ws+3220');
  for (const bad of ['http://hub.example:3220/api/ext', 'https://hub.example/api/ext', 'ftp://hub.example/x']) {
    assert.throws(() => hubUrlFromAddress(bad), /ws/, `unsupported scheme rejected: ${bad}`);
  }
  // Issue #13 G: port 0 in a full URL is rejected (bare form already was),
  // and no path/query/fragment is silently discarded — the only path
  // allowed is exactly /api/ext, in either form.
  for (const bad of ['ws://hub.example:0/api/ext', 'wss://hub.example:0/api/ext',
    'ws://[::1]:0/api/ext', 'ws://hub.example:000/api/ext']) {
    assert.throws(() => hubUrlFromAddress(bad), /端口/, `port 0 rejected: ${bad}`);
  }
  assert.equal(hubUrlFromAddress('127.0.0.1:3220/api/ext'), 'ws://127.0.0.1:3220/api/ext',
    'bare address ending in exactly /api/ext is allowed');
  assert.equal(hubUrlFromAddress('[::1]:3220/api/ext'), 'ws://[::1]:3220/api/ext');
  for (const bad of [
    'ws://hub.example:3220', 'ws://hub.example:3220/', 'wss://hub.example',
    'ws://hub.example:3220/other', 'ws://hub.example:3220/api',
    'ws://hub.example:3220/api/ext/', 'ws://hub.example:3220/api/ext/extra',
    'ws://hub.example:3220/api/ext?x=1', 'ws://hub.example:3220/api/ext#frag',
    'ws://hub.example:3220/api/ext?', 'ws://hub.example:3220/api/ext#',
    'ws://hub.example:3220?x=1', 'wss://hub.example/other?x=1#frag',
    '127.0.0.1:3220/', '127.0.0.1:3220/other', '127.0.0.1:3220/api/ext/',
    '127.0.0.1:3220/api/ext?x=1', '127.0.0.1:3220/api/ext#frag',
    '127.0.0.1:3220?x=1', '127.0.0.1:3220#frag', 'hub.example/other',
  ]) {
    assert.throws(() => hubUrlFromAddress(bad), /\/api\/ext/,
      `non-/api/ext path or query/fragment rejected, not dropped: ${bad}`);
  }
  // addressOfHubUrl round-trips every normalized form; plain ws:port
  // still displays compactly, wss/port-less as the full URL.
  assert.equal(addressOfHubUrl('wss://hub.example:3220/api/ext'), 'wss://hub.example:3220/api/ext');
  assert.equal(addressOfHubUrl('wss://hub.example/api/ext'), 'wss://hub.example/api/ext');
  assert.equal(addressOfHubUrl('ws://hub.example/api/ext'), 'ws://hub.example/api/ext');
  assert.equal(addressOfHubUrl('ws://[::1]:3220/api/ext'), '[::1]:3220');
  for (const input of ['127.0.0.1:3220', '192.168.1.5', '[::1]:3220', '[::1]',
    'ws://192.168.1.5:4000/api/ext', 'wss://hub.example:3220/api/ext',
    'wss://hub.example/api/ext', 'ws://hub.example/api/ext',
    'ws://hub.example:80/api/ext', 'wss://hub.example:443/api/ext',
    'ws://[::1]:3220/api/ext', 'wss://[::1]/api/ext']) {
    const stored = hubUrlFromAddress(input);
    assert.equal(hubUrlFromAddress(addressOfHubUrl(stored)), stored,
      `round-trip ${input} -> ${stored} -> ${addressOfHubUrl(stored)}`);
  }
  assert.deepEqual(parseHubUrl('wss://hub.example/api/ext'), { host: 'hub.example', port: 443 });
  assert.deepEqual(parseHubUrl('ws://hub.example/api/ext'), { host: 'hub.example', port: 80 });
  assert.equal(detectBrowserKind('Mozilla/5.0 Chrome/131.0 Safari/537.36 Edg/131.0'), 'edge');
  assert.equal(detectBrowserKind('Mozilla/5.0 Chrome/131.0 Safari/537.36 Vivaldi/7.0'), 'vivaldi');
  assert.equal(detectBrowserKind('', [{ brand: 'Microsoft Edge' }, { brand: 'Chromium' }]), 'edge');
  assert.equal(detectBrowserKind('Mozilla/5.0 Chrome/131.0 Safari/537.36'), 'chrome');
  assert.equal(detectBrowserKind('Mozilla/5.0 Chrome/131.0 Safari/537.36 Helium/1.0'), 'helium');
  assert.equal(detectBrowserKind('', [{ brand: 'Helium' }, { brand: 'Chromium' }]), 'helium');
  // Issue #13 G: the token binding key includes the scheme, so ws and wss
  // on the same host:port are different addresses; an explicit default
  // port keys the same as the port-less form.
  assert.equal(pairingKeyOfHubUrl('ws://192.168.1.5:3220/api/ext'), 'ws://192.168.1.5:3220');
  assert.equal(pairingKeyOfHubUrl('wss://192.168.1.5:3220/api/ext'), 'wss://192.168.1.5:3220');
  assert.notEqual(pairingKeyOfHubUrl('ws://hub.example:3220/api/ext'),
    pairingKeyOfHubUrl('wss://hub.example:3220/api/ext'),
    'ws<->wss same host:port: different binding keys');
  assert.equal(pairingKeyOfHubUrl('ws://hub.example:80/api/ext'),
    pairingKeyOfHubUrl('ws://hub.example/api/ext'));
  assert.equal(pairingKeyOfHubUrl('wss://hub.example:443/api/ext'),
    pairingKeyOfHubUrl('wss://hub.example/api/ext'));
  assert.notEqual(pairingKeyOfHubUrl('ws://hub.example/api/ext'),
    pairingKeyOfHubUrl('wss://hub.example:80/api/ext'));
  assert.equal(pairingKeyOfHubUrl('ws://[::1]:3220/api/ext'), 'ws://[::1]:3220');
  assert.equal(pairingKeyOfHubUrl('http://hub.example:3220/api/ext'), null);
  assert.equal(pairingKeyOfHubUrl('not a url'), null);
  assert.equal(detectBrowserKind(''), 'unknown');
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
    { url: 'https://muse.ai/thread/2', via: 'full' },
  );
  const status = await hub.request('vivaldi-dell', 'status');
  assert.deepEqual(status.attachedSites, []);
  assert.deepEqual(status.evalVia, { muse: 'direct' });
  assert.equal(status.tabs.length, 1);

  // Stage 3 methods are implemented; truly unknown ones still get
  // unknown_method and the connection stays up.
  const snap = await hub.request('vivaldi-dell', 'snapshot', { site: 'muse' });
  assert.match(snap.outline, /- button "Projects" \[ref=e3\]/);
  assert.deepEqual((await hub.request('vivaldi-dell', 'status')).attachedSites, ['muse']);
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

await test('flapping link keeps backing off until 60s stable (no reconnect storm)', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['c'.repeat(64)]: null } }); // default ping 5s
  const { connection } = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'c'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected(); await flush();
  assert.equal(connection.pingIntervalMs, 5_000, 'default hub ping 5s (15s death)');
  // Short-lived connections must NOT reset backoff on hello.
  hub.drop('vivaldi-dell'); await flush();
  await timers.advance(1_000); await flush();
  assert.equal(connection.state, 'connected');
  hub.drop('vivaldi-dell'); await flush();
  await timers.advance(1_999); await flush();
  assert.equal(hub.connectCount, 2, 'second flap waits 2s, not 1s');
  await timers.advance(1); await flush();
  assert.equal(connection.state, 'connected');
  hub.drop('vivaldi-dell'); await flush();
  await timers.advance(3_999); await flush();
  assert.equal(hub.connectCount, 3, 'third flap waits 4s');
  await timers.advance(1); await flush();
  assert.equal(connection.state, 'connected');
  // Stay up 60s (ping every 5s keeps the 15s watchdog fed): backoff resets.
  for (let i = 0; i < 12; i++) { await timers.advance(5_000); hub.ping('vivaldi-dell'); await flush(); }
  assert.equal(connection.state, 'connected');
  hub.drop('vivaldi-dell'); await flush();
  await timers.advance(1_000); await flush();
  assert.equal(connection.state, 'connected', 'stable 60s reset backoff to 1s');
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

await test('unauthorized hello -> token cleared, manual re-pair only (no auto pair_request)', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['e'.repeat(64)]: null } });
  const config = { hubUrl: 'ws://x/api/ext', token: 'f'.repeat(64), browserId: 'vivaldi-dell', browserKind: 'vivaldi' };
  const { connection } = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await connection.ensureConnected();
  await flush();
  // Bad token: cleared and stops — re-pairing is manual (options click).
  assert.equal(config.token, null);
  assert.equal(connection.state, 'unpaired');
  assert.equal(hub.pendingPairs.length, 0);
  assert.equal(hub.connectCount, 1, 'hello attempt only, no automatic pair_request');
  await timers.advance(60_000);
  assert.equal(hub.connectCount, 1);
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
  // Superseded side must not fight back. (Ping the owner midway: the
  // hub's huge pingIntervalMs is clamped to 25 s, so its watchdog is
  // 75 s and would otherwise reconnect on its own.)
  await timers.advance(60_000);
  hub.ping('vivaldi-dell');
  await flush();
  await timers.advance(60_000);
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

await test('reload_extension: answers first, then reloads the SW from disk (hub-driven extension update)', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 31, url: 'https://muse.ai/', lastAccessed: 1 }]);
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  await tabs.claim({ site: 'muse', tabId: 31 });
  let reloaded = 0;
  const prev = globalThis.chrome;
  globalThis.chrome = { ...(prev || {}), runtime: { ...(prev?.runtime || {}), reload: () => { reloaded += 1; }, getManifest: () => ({ version: '0.4.39' }) } };
  try {
    const r = await tabs.handlers().reload_extension({ site: 'muse' });
    assert.deepEqual(r, { ok: true, reloadInMs: 800, version: '0.4.39' }, 'response precedes the reload');
    assert.equal(reloaded, 0, 'not reloaded synchronously: the response must go out first');
    await timers.advance(800);
    assert.equal(reloaded, 1, 'chrome.runtime.reload() called once after the beat');
  } finally { globalThis.chrome = prev; }
});

await test('tab events: user close, navigation dedupe, claim switch, close', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 31, url: 'https://muse.ai/thread/a' },
    { id: 32, url: 'https://muse.ai/thread/b' },
  ]);
  const events = [];
  const tabs = new TabManager(adapter, {
    sendEvent: (event, params) => { events.push({ event, params }); return true; },
    timers,
  });
  const tabEvents = () => events.filter((e) => e.event === 'tab').map((e) => e.params);

  await tabs.claim({ site: 'muse', tabId: 31 });
  // In-site navigation reported by both onUpdated and onCommitted: one event.
  await tabs.onTabNavigated(31, 'https://muse.ai/thread/a2');
  await tabs.onTabNavigated(31, 'https://muse.ai/thread/a2');
  assert.deepEqual(tabEvents(), [
    { site: 'muse', tabId: 31, change: 'navigated', url: 'https://muse.ai/thread/a2' },
  ]);
  assert.equal(adapter.session.abTabs['31'].url, 'https://muse.ai/thread/a2');
  assert.deepEqual(adapter.session.abClaims, { muse: 31 });

  // Claim switch: old page gets tab closed (last URL), autoDiscardable restored.
  events.length = 0;
  await tabs.claim({ site: 'muse', tabId: 32 });
  assert.deepEqual(tabEvents(), [
    { site: 'muse', tabId: 31, change: 'closed', url: 'https://muse.ai/thread/a2' },
  ]);
  assert.equal(adapter.tabs.get(31).autoDiscardable, true);
  assert.equal(adapter.tabs.get(32).autoDiscardable, false);
  assert.deepEqual(adapter.session.abClaims, { muse: 32 });

  // Off-site navigation: navigated then closed, claim cleared + persisted.
  events.length = 0;
  await tabs.onTabNavigated(32, 'https://example.com/');
  assert.deepEqual(tabEvents().map((e) => e.change), ['navigated', 'closed']);
  assert.equal(tabEvents()[1].url, 'https://muse.ai/thread/b');
  assert.equal(adapter.tabs.get(32).autoDiscardable, true);
  assert.deepEqual(adapter.session.abClaims, {});

  // User closes the claim tab: closed with last URL.
  await tabs.claim({ site: 'muse', tabId: 31 });
  events.length = 0;
  await adapter.removeTab(31);
  await tabs.onTabRemoved(31);
  assert.deepEqual(tabEvents(), [
    { site: 'muse', tabId: 31, change: 'closed', url: 'https://muse.ai/thread/a' },
  ]);

  // Hub close / open fresh also emit closed exactly once.
  const opened = await tabs.open({ site: 'muse', url: 'https://muse.ai/' });
  events.length = 0;
  await tabs.close({ site: 'muse' });
  assert.deepEqual(tabEvents(), [
    { site: 'muse', tabId: opened.tabId, change: 'closed', url: 'https://muse.ai/' },
  ]);
  const again = await tabs.open({ site: 'muse', url: 'https://muse.ai/' });
  events.length = 0;
  const fresh = await tabs.open({ site: 'muse', url: 'https://muse.ai/', fresh: true });
  assert.notEqual(fresh.tabId, again.tabId);
  assert.deepEqual(tabEvents().map((e) => [e.change, e.tabId]), [['closed', again.tabId]]);
});

await test('open reuses exact-URL candidate; SW-restart prune protects claim', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 41, url: 'https://hark.com/chat', lastAccessed: 3 },
    { id: 42, url: 'https://muse.ai/thread/claim' },
    { id: 43, url: 'https://muse.ai/thread/leftover' },
  ]);
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  const before = adapter.tabs.size;
  assert.deepEqual(await tabs.open({ site: 'hark', url: 'https://hark.com/chat' }), { tabId: 41 });
  assert.equal(adapter.tabs.size, before, 'exact-URL candidate reused, no new tab');

  // Simulate SW restart: marks + claims only in storage.session, fresh manager.
  adapter.session.abTabs = {
    42: { site: 'muse', url: 'https://muse.ai/thread/claim' },
    43: { site: 'muse', url: 'https://muse.ai/thread/leftover' },
  };
  adapter.session.abClaims = { muse: 42 };
  const restarted = new TabManager(adapter, { sendEvent: () => true, timers });
  assert.deepEqual(await restarted.prune({ site: 'muse' }), { closed: 1 });
  assert.ok(await adapter.getTab(42), 'persisted claim page survives prune before re-claim');
  assert.equal(await adapter.getTab(43), null, 'leftover pruned');
  assert.equal(restarted.claimedTabId('muse'), 42);
});

await test('eval error classification (§9)', async () => {
  assert.equal(classifyEvalFailure(new Error('No tab with id: 7')).code, 'tab_gone');
  const frame = classifyEvalFailure(new Error('Frame with ID 0 was removed.'));
  assert.equal(frame.code, 'internal');
  assert.match(frame.message, /target closed/);
  assert.equal(classifyEvalFailure(new Error('The tab was discarded')).code, 'internal');
  assert.equal(classifyEvalFailure(new Error('ReferenceError: x is not defined')).code, 'eval_error');
  assert.equal(classifyEvalFailure(new Error('Cannot access contents of the page. Extension manifest must request permission to access the respective host.')).code, 'tab_gone', 'host-permission race is tab_gone, not eval_error');

  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 51, url: 'https://muse.ai/' }]);
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  await tabs.claim({ site: 'muse', tabId: 51 });
  adapter.evalImpl = async () => { throw new Error('No tab with id: 51'); };
  await assert.rejects(tabs.eval({ site: 'muse', expression: '1' }), (e) => e.code === 'tab_gone');
  adapter.evalVia = 'nonce';
  adapter.evalImpl = async () => 42;
  assert.deepEqual(await tabs.eval({ site: 'muse', expression: '42' }), { value: 42 });
  assert.deepEqual((await tabs.status()).evalVia, { muse: 'nonce' });
});

await test('chrome adapter: InjectionResult.error, CSP nonce fallback, nav soft timeout', async () => {
  const listeners = { committed: new Set(), history: new Set() };
  let scriptResult = [{ result: { ok: true, via: 'direct', value: 2 } }];
  globalThis.chrome = {
    scripting: { executeScript: async (opts) => {
      if (opts.func) return [{ result: await opts.func(...opts.args) }];
      return scriptResult;
    } },
    webNavigation: {
      onCommitted: {
        addListener: (fn) => listeners.committed.add(fn),
        removeListener: (fn) => listeners.committed.delete(fn),
      },
      onHistoryStateUpdated: {
        addListener: (fn) => listeners.history.add(fn),
        removeListener: (fn) => listeners.history.delete(fn),
      },
    },
  };
  try {
    const adapter = createChromeAdapter();
    // Page-side throw surfaced via InjectionResult.error, not a null value.
    globalThis.chrome.scripting.executeScript = async () => [{ error: { message: 'ReferenceError: boom' } }];
    await assert.rejects(adapter.executeScript(1, 'boom'), (e) => e.code === 'eval_error' && /boom/.test(e.message));

    // CSP: probe decides nonce; nonce script carries the result.
    const fakeWindow = {};
    globalThis.window = fakeWindow;
    globalThis.document = {
      querySelector: () => ({ nonce: 'test-nonce' }),
      createElement: () => ({ nonce: '', textContent: '', remove() {} }),
      head: {
        appendChild(script) {
          assert.equal(script.nonce, 'test-nonce');
          // Execute the inline script like the page would.
          new Function('window', script.textContent)(fakeWindow);
        },
      },
    };
    globalThis.chrome.scripting.executeScript = async (opts) => [{ result: await opts.func(...opts.args) }];
    // CSP probe: eval itself is blocked (simulated by replacing the
    // global eval the injected func resolves), so the probe decides
    // nonce before the expression runs; it then executes exactly once.
    const realEval = globalThis.eval;
    globalThis.eval = () => {
      const e = new Error("Refused to evaluate a string as JavaScript because 'unsafe-eval'");
      e.name = 'EvalError';
      throw e;
    };
    try {
      const expr = `(() => { window.__cspRuns = (window.__cspRuns || 0) + 1;`
        + ` return Promise.resolve(42); })()`;
      assert.deepEqual(await adapter.executeScript(1, expr), { value: 42, via: 'nonce' });
      assert.equal(fakeWindow.__cspRuns, 1, 'expression executed once via nonce');
    } finally {
      globalThis.eval = realEval;
    }
    assert.deepEqual(fakeWindow.__abR, {}, 'result slot cleaned up');

    // An expression that itself throws EvalError (nested eval) after a
    // side effect must NOT be re-run through the nonce path: the probe
    // already proved direct eval is allowed.
    await assert.rejects(
      adapter.executeScript(1, `(() => { window.__directRuns = (window.__directRuns || 0) + 1;`
        + ` const e = new Error('nested eval refused'); e.name = 'EvalError'; throw e; })()`),
      (e) => e.code === 'eval_error' && e.via === 'direct' && /nested eval/.test(e.message),
    );
    assert.equal(fakeWindow.__directRuns, 1, 'EvalError from the expression: no duplicate execution');

    // Non-CSP page error stays direct eval_error.
    await assert.rejects(
      adapter.executeScript(1, `(() => { throw new TypeError('nope'); })()`),
      (e) => e.code === 'eval_error' && e.via === 'direct' && /nope/.test(e.message),
    );

    // Debugger forwarding (stage 3): attach/detach/sendCommand pass through.
    const dbgCalls = [];
    globalThis.chrome.debugger = {
      attach: async (target, version) => dbgCalls.push(['attach', target, version]),
      detach: async (target) => dbgCalls.push(['detach', target]),
      sendCommand: async (target, method, params) => { dbgCalls.push(['send', target, method, params]); return { ok: 1 }; },
      getTargets: async () => [{ tabId: 7, attached: true, url: 'https://muse.ai/' }],
    };
    await adapter.debuggerAttach(7);
    assert.deepEqual(await adapter.debuggerSend(7, 'DOM.enable', {}), { ok: 1 });
    assert.deepEqual(await adapter.debuggerGetTargets(),
      [{ tabId: 7, attached: true, url: 'https://muse.ai/' }]);
    await adapter.debuggerDetach(7);
    assert.deepEqual(dbgCalls, [
      ['attach', { tabId: 7 }, '1.3'],
      ['send', { tabId: 7 }, 'DOM.enable', {}],
      ['detach', { tabId: 7 }],
    ]);

    // Navigation soft timeout resolves null and removes listeners.
    const soft = adapter.waitNavigation(9, 10);
    assert.equal(listeners.committed.size, 1);
    assert.equal(await soft, null);
    assert.equal(listeners.committed.size, 0);
    assert.equal(listeners.history.size, 0);
    // Committed path resolves the URL.
    const committed = adapter.waitNavigation(9, 10_000);
    for (const fn of listeners.committed) fn({ tabId: 9, frameId: 0, url: 'https://muse.ai/x' });
    assert.equal(await committed, 'https://muse.ai/x');
    assert.equal(listeners.committed.size, 0);
  } finally {
    delete globalThis.chrome;
    delete globalThis.window;
    delete globalThis.document;
  }
});

await test('navigate soft timeout returns current URL', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 61, url: 'https://muse.ai/thread/1' }]);
  adapter.timers = timers;
  adapter.navNeverCommits = true;
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  await tabs.claim({ site: 'muse', tabId: 61 });
  const pending = tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/1#hash' });
  await flush();
  await timers.advance(5_000);
  assert.deepEqual(await pending, { url: 'https://muse.ai/thread/1', via: 'spa' }); // same pathname: already there, no reload
});

await test('navigate prefers SPA anchor click over full reload', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 62, url: 'https://muse.ai/' }]);
  adapter.timers = timers;
  // Page has a router anchor for the target; clicking it routes in place.
  adapter.evalImpl = async (tabId, expression) => {
    if (expression.includes("querySelectorAll('a[href]')")) {
      adapter.tabs.get(tabId).url = 'https://muse.ai/thread/9';
      return 'https://muse.ai/thread/9';
    }
    return { tabId, expression };
  };
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  await tabs.claim({ site: 'muse', tabId: 62 });
  const updatesBefore = adapter.updateCalls.length;
  const pending = tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/9' });
  await flush();
  await timers.advance(200);
  assert.deepEqual(await pending, { url: 'https://muse.ai/thread/9', via: 'spa' });
  assert.equal(adapter.updateCalls.length, updatesBefore, 'no tabs.update full reload');
});

await test('navigate SPA attempt hung falls back to full navigation', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 63, url: 'https://muse.ai/' }]);
  adapter.timers = timers;
  // Anchor-click eval never settles (hung/discarded page): navigate must
  // cap the SPA attempt and revive via tabs.update, not stall the queue.
  adapter.evalImpl = async () => new Promise(() => {});
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  await tabs.claim({ site: 'muse', tabId: 63 });
  const pending = tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/9' });
  await flush();
  await timers.advance(2_500);
  await flush();
  assert.deepEqual(await pending, { url: 'https://muse.ai/thread/9', via: 'full' });
});

await test('navigate mode spa: no anchor -> pushState + popstate (document survives), hub verifies the view', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 64, url: 'https://muse.ai/thread/1' }]);
  adapter.timers = timers;
  // No anchor for the target (thread not in the sidebar): the router gets the
  // pushed route + popstate — what back/forward does — and re-renders in place.
  adapter.evalImpl = async (tabId, expression) => {
    if (expression.includes("querySelectorAll('a[href]')")) return ''; // no anchor
    if (expression.includes('history.pushState')) {
      const m = /const path = "([^"]+)"/.exec(expression);
      adapter.tabs.get(tabId).url = 'https://muse.ai' + m[1];
      return 'pushed';
    }
    return { tabId, expression };
  };
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers });
  await tabs.claim({ site: 'muse', tabId: 64 });
  const updatesBefore = adapter.updateCalls.length;
  const pending = tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/2', mode: 'spa' });
  await flush();
  assert.deepEqual(await pending, { url: 'https://muse.ai/thread/2', via: 'spa-push' });
  assert.equal(adapter.updateCalls.length, updatesBefore, 'no tabs.update: the document (and muse runtime) survives');
  // Without the mode the old behaviour stands: full navigation.
  const full = tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/3' });
  await flush();
  await timers.advance(5_000);
  await flush();
  assert.equal((await full).via, 'full');
});

await test('dispatch timeout, oversized outbound, proto_mismatch slow retry', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null } });
  const connection = new HubConnection({
    getConfig: async () => ({ hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell', pairedHost: 'ws://x' }),
    createSocket: hub.createSocket,
    handlers: {
      status: () => new Promise(() => {}), // never settles
      eval: async () => ({ value: 'x'.repeat(17 * 1024 * 1024) }),
    },
    timers,
    random: () => 0.5,
  });
  await connection.ensureConnected();
  await flush();
  const timedOut = assert.rejects(
    hub.request('vivaldi-dell', 'status'),
    (e) => e.code === 'timeout' && /timed out after 5000 ms/.test(e.message),
  );
  await flush(); // let dispatch register its timeout timer
  await timers.advance(5_000);
  await timedOut;
  await assert.rejects(
    hub.request('vivaldi-dell', 'eval', { site: 'muse', expression: '1' }),
    (e) => e.code === 'too_large',
  );
  assert.equal(connection.state, 'connected');
  connection.stop();

  const hub2 = new MockHub({ tokens: { ['a'.repeat(64)]: null }, expectedProto: 99 });
  const timers2 = new FakeTimers();
  const ext2 = makeExtension({
    hub: hub2, adapter: new FakeAdapter(), timers: timers2,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await ext2.connection.ensureConnected();
  await flush();
  assert.equal(ext2.connection.state, 'waiting');
  await timers2.advance(10_000);
  assert.equal(hub2.connectCount, 1, 'proto_mismatch does not fast-retry');
  await timers2.advance(50_000);
  await flush();
  assert.equal(hub2.connectCount, 2);
  ext2.connection.stop();
});

await test('welcome validation, handshake drop, label hint, superseded release', async () => {
  // Bad pingIntervalMs falls back to the 5s default instead of a watchdog spin loop.
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null }, pingIntervalMs: 'soon' });
  const ext = makeExtension({
    hub, adapter: new FakeAdapter(), timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await ext.connection.ensureConnected();
  await flush();
  assert.equal(ext.connection.state, 'connected');
  assert.equal(ext.connection.pingIntervalMs, 5_000);
  ext.connection.stop();

  // Negotiated protoVersion beyond ours: slow retry, not connected.
  const timers2 = new FakeTimers();
  const hub2 = new MockHub({ tokens: { ['a'.repeat(64)]: null }, welcomeProtoVersion: 99 });
  const ext2 = makeExtension({
    hub: hub2, adapter: new FakeAdapter(), timers: timers2,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await ext2.connection.ensureConnected();
  await flush();
  assert.notEqual(ext2.connection.state, 'connected');
  await timers2.advance(10_000);
  assert.equal(hub2.connectCount, 1);
  ext2.connection.stop();

  // Request before welcome is dropped (logged), never answered.
  const timers3 = new FakeTimers();
  const logs = [];
  const hub3 = new MockHub({ tokens: { ['a'.repeat(64)]: null }, holdHello: true });
  const ext3 = makeExtension({
    hub: hub3, adapter: new FakeAdapter(), timers: timers3, logs,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await ext3.connection.ensureConnected();
  await flush();
  assert.equal(ext3.connection.state, 'handshaking');
  hub3.heldSockets[0].deliver(JSON.stringify({ id: 'h-1', method: 'status', params: {} }));
  await flush();
  assert.equal(hub3.pending.size, 0);
  assert.ok(logs.some((m) => /握手未完成/.test(m)));
  ext3.connection.stop();

  // A token with an unusable browserId (old link flow leftover) is dropped;
  // the extension then waits for a manual 配对/连接 instead of auto-pairing.
  const hub4 = new MockHub({ tokens: {} });
  const config4 = { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'bad id!', browserKind: 'edge' };
  const ext4 = makeExtension({
    hub: hub4, adapter: new FakeAdapter(), timers: new FakeTimers(), config: config4,
  });
  await ext4.connection.ensureConnected();
  await flush();
  assert.equal(config4.token, null, 'stale token cleared');
  assert.equal(ext4.connection.state, 'unpaired');
  assert.equal(hub4.pendingPairs.length, 0);
  ext4.connection.stop();

  // Superseded side may retry once after ~5 minutes (alarms cadence).
  const timers5 = new FakeTimers();
  let now = 1_000_000;
  const token = 'a'.repeat(64);
  const hub5 = new MockHub({ tokens: { [token]: null }, pingIntervalMs: 3_600_000 });
  const config = { hubUrl: 'ws://x/api/ext', token, browserId: 'vivaldi-dell' };
  const first = makeExtension({ hub: hub5, adapter: new FakeAdapter(), timers: timers5, config, now: () => now });
  await first.connection.ensureConnected();
  await flush();
  const second = makeExtension({ hub: hub5, adapter: new FakeAdapter(), timers: timers5, config, now: () => now });
  await second.connection.ensureConnected();
  await flush();
  assert.equal(first.connection.state, 'superseded');
  await first.connection.ensureConnected();
  assert.equal(first.connection.state, 'superseded', 'no immediate fight-back');
  now += 5 * 60_000;
  await first.connection.ensureConnected();
  await flush();
  assert.equal(first.connection.state, 'connected');
  assert.equal(second.connection.state, 'superseded');
  first.connection.stop();
  second.connection.stop();
});


await test('manual pairing: no auto-connect; click requests, approve hellos; reject backs off; revoke waits for click', async () => {
  // Unpaired without the options click: never connects, not even to localhost.
  {
    const hub0 = new MockHub({ tokens: {} });
    const ext0 = makeExtension({ hub: hub0, adapter: new FakeAdapter(), timers: new FakeTimers(), config: { hubUrl: 'ws://127.0.0.1:3220/api/ext', token: null, browserId: null, browserKind: 'edge' } });
    await ext0.connection.ensureConnected();
    await flush();
    assert.equal(ext0.connection.state, 'unpaired');
    assert.equal(hub0.connectCount, 0, 'unpaired extension must not auto-connect to the local hub');
    ext0.connection.stop();
  }
  // After the click (pairRequested): pair_request, waits in `pairing`.
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: {} });
  const config = { hubUrl: 'ws://127.0.0.1:3220/api/ext', token: null, browserId: null, browserKind: 'edge', pairRequested: true };
  const ext = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await ext.connection.ensureConnected();
  await flush();
  assert.equal(ext.connection.state, 'pairing');
  assert.equal(hub.pendingPairs.length, 1);
  assert.equal(hub.pendingPairs[0].browserKind, 'edge');
  assert.equal(hub.pendingPairs[0].requestId, 'req-test-1');
  assert.ok(hub.pendingPairs[0].extVersion);
  assert.match(ext.connection.detail, /edge-testhost/);
  // Console approves (renamed): token+browserId stored, immediate hello.
  const { token } = hub.approvePair('edge-dell');
  await flush();
  assert.equal(config.token, token);
  assert.equal(config.browserId, 'edge-dell');
  assert.equal(config.pairedHost, 'ws://127.0.0.1:3220', 'token bound to the paired scheme://host:port');
  assert.ok(hub.events.some((e) => e.event === 'pair_ack' && e.params.requestId === 'req-test-1'),
    'extension acked after persisting (hub counts the token delivered only then)');
  assert.equal(ext.connection.state, 'connected');
  assert.equal(hub.connectCount, 2, 'pair connection + hello connection');
  // Revoked while connected (hub closes 4003): token cleared, waits for a
  // manual 配对/连接 — no automatic pair_request.
  hub.connections.get('edge-dell').socket.serverClose(4003, 'token revoked');
  hub.tokens.delete(token);
  await flush();
  assert.equal(config.token, null);
  assert.equal(ext.connection.state, 'unpaired');
  assert.equal(hub.pendingPairs.length, 0);
  ext.connection.stop();

  // Explicit rejection ends the manual request: no re-request at all until
  // the user clicks 配对/连接 again.
  const timers2 = new FakeTimers();
  const hub2 = new MockHub({ tokens: {} });
  const config2 = { hubUrl: 'ws://x/api/ext', token: null, browserId: null, browserKind: 'vivaldi', pairRequested: true };
  const ext2 = makeExtension({ hub: hub2, adapter: new FakeAdapter(), timers: timers2, config: config2 });
  await ext2.connection.ensureConnected();
  await flush();
  hub2.rejectPair();
  await flush();
  assert.equal(ext2.connection.state, 'waiting');
  await timers2.advance(10 * 60_000);
  await flush();
  assert.equal(hub2.connectCount, 1, 'rejected pairing never auto re-requests');
  assert.equal(ext2.connection.state, 'unpaired');
  assert.equal(config2.pairRequested, false);
  ext2.connection.stop();

  // Paused (options 断开配对): never connects until re-pair clears it.
  const hub3 = new MockHub({ tokens: {} });
  const ext3 = makeExtension({
    hub: hub3, adapter: new FakeAdapter(), timers: new FakeTimers(),
    config: { hubUrl: 'ws://x/api/ext', token: null, browserId: null, browserKind: 'edge', paused: true },
  });
  await ext3.connection.ensureConnected();
  await flush();
  assert.equal(ext3.connection.state, 'unpaired');
  assert.equal(hub3.connectCount, 0);
  ext3.connection.stop();

  // Hello with a revoked token (hub restarted after revoke): unauthorized
  // clears the token and waits for a manual re-pair.
  const timers4 = new FakeTimers();
  const hub4 = new MockHub({ tokens: {} });
  const config4 = { hubUrl: 'ws://x/api/ext', token: 'b'.repeat(64), browserId: 'edge-dell', browserKind: 'edge' };
  const ext4 = makeExtension({ hub: hub4, adapter: new FakeAdapter(), timers: timers4, config: config4 });
  await ext4.connection.ensureConnected();
  await flush();
  assert.equal(config4.token, null);
  assert.equal(ext4.connection.state, 'unpaired');
  assert.equal(hub4.pendingPairs.length, 0);
  ext4.connection.stop();
});


// P1 (PR #9 review): a paired token must never be hello-ed to a different
// host. Changing the hub address disconnects from the old hub, clears the
// pairing; the new address is only pair_requested after a manual click (§10).
await test('hub address change clears pairing, never hellos old token to new host', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: 'edge-dell' } });
  const config = {
    hubUrl: 'ws://127.0.0.1:3220/api/ext', token: 'a'.repeat(64),
    browserId: 'edge-dell', browserKind: 'edge',
  };
  const ext = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await ext.connection.ensureConnected();
  await flush();
  assert.equal(ext.connection.state, 'connected');
  assert.equal(hub.hellos.length, 1);
  // User edits the address to another machine (options save + restart).
  config.hubUrl = 'ws://192.168.1.5:3220/api/ext';
  await ext.connection.restart();
  await flush();
  assert.equal(config.token, null, 'old pairing cleared on address change');
  assert.equal(config.pairedHost, null);
  assert.equal(ext.connection.state, 'unpaired', 'new address waits for manual 配对/连接');
  assert.equal(hub.pendingPairs.length, 0);
  assert.ok(!hub.hellos.some((h) => h.url.includes('192.168.1.5')),
    'no hello (with the old token) was ever sent to the new host');
  ext.connection.stop();

  // Legacy pairing without pairedHost (pre-binding): also re-pairs instead
  // of trusting the current address with the stored token.
  const hub2 = new MockHub({ tokens: {} });
  const config2 = {
    hubUrl: 'ws://127.0.0.1:3220/api/ext', token: 'b'.repeat(64),
    browserId: 'edge-dell', browserKind: 'edge', pairedHost: null,
  };
  const ext2 = makeExtension({ hub: hub2, adapter: new FakeAdapter(), timers: new FakeTimers(), config: config2 });
  await ext2.connection.ensureConnected();
  await flush();
  assert.equal(config2.token, null);
  assert.equal(ext2.connection.state, 'unpaired');
  assert.equal(hub2.hellos.length, 0);
  ext2.connection.stop();
});


// Issue #13 G: the binding key includes the scheme, so switching
// ws<->wss on the same host:port is an address change — the old token is
// cleared and never hello-ed over the other protocol. A pre-scheme stored
// key (bare host:port) likewise never matches: protocol unknown, re-pair.
await test('scheme change (ws<->wss same host:port) clears pairing, never hellos old token', async () => {
  for (const [from, to] of [
    ['ws://127.0.0.1:3220/api/ext', 'wss://127.0.0.1:3220/api/ext'],
    ['wss://127.0.0.1:3220/api/ext', 'ws://127.0.0.1:3220/api/ext'],
  ]) {
    const hub = new MockHub({ tokens: { ['a'.repeat(64)]: 'edge-dell' } });
    const config = {
      hubUrl: from, token: 'a'.repeat(64),
      browserId: 'edge-dell', browserKind: 'edge',
    };
    const ext = makeExtension({ hub, adapter: new FakeAdapter(), timers: new FakeTimers(), config });
    await ext.connection.ensureConnected();
    await flush();
    assert.equal(ext.connection.state, 'connected', `paired over ${from}`);
    assert.equal(hub.hellos.length, 1);
    assert.equal(hub.hellos[0].url, from);
    // User edits only the scheme (options save + restart).
    config.hubUrl = to;
    await ext.connection.restart();
    await flush();
    assert.equal(config.token, null, `old pairing cleared on ${from} -> ${to}`);
    assert.equal(config.pairedHost, null);
    assert.equal(ext.connection.state, 'unpaired', 'new protocol waits for manual 配对/连接');
    assert.equal(hub.pendingPairs.length, 0);
    assert.ok(!hub.hellos.some((h) => h.url === to),
      `no hello (with the old token) was ever sent over ${to}`);
    ext.connection.stop();
  }

  // Legacy pre-scheme binding key: even at the same host:port the token
  // is dropped instead of being trusted under an unknown protocol.
  const hub = new MockHub({ tokens: {} });
  const config = {
    hubUrl: 'ws://127.0.0.1:3220/api/ext', token: 'b'.repeat(64),
    browserId: 'edge-dell', browserKind: 'edge', pairedHost: '127.0.0.1:3220',
  };
  const ext = makeExtension({ hub, adapter: new FakeAdapter(), timers: new FakeTimers(), config });
  await ext.connection.ensureConnected();
  await flush();
  assert.equal(config.token, null, 'pre-scheme pairedHost cleared');
  assert.equal(ext.connection.state, 'unpaired');
  assert.equal(hub.hellos.length, 0, 'legacy token never hello-ed');
  ext.connection.stop();
});


// ---- stage 3: debugger primitives (protocol §4/§4.1/§6/§9) ----

async function makeStage3({ idleDetachMs = 5000 } = {}) {
  const timers = new FakeTimers();
  const hub = new MockHub({
    tokens: { ['a'.repeat(64)]: null },
    pingIntervalMs: 3_600_000, // keep the watchdog out of idle-timer advances
    policy: { debuggerIdleDetachMs: idleDetachMs, heartbeatMs: 60000 },
  });
  const adapter = new FakeAdapter([{ id: 11, url: 'https://muse.ai/thread/1', title: 'Muse' }]);
  const ext = makeExtension({
    hub, adapter, timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await ext.connection.ensureConnected();
  await flush();
  await hub.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 11 });
  const req = (method, params) => hub.request('vivaldi-dell', method, params);
  const attachEvents = () => hub.eventsNamed('attach').map((e) => e.params);
  return { timers, hub, adapter, req, attachEvents, ...ext };
}

await test('stage3 pure helpers: ax outline grammar, key specs, timeouts', async () => {
  const { outline, refs } = axOutline(defaultAxNodes(), 200);
  assert.equal(outline, [
    '- WebArea "muse" [ref=e1]',
    '  - heading "Welcome" [level=1] [ref=e2]',
    '  - button "Projects" [ref=e3]',
    '  - textbox "Message" [ref=e4]',
    '  - button "Send" [disabled] [ref=e5]',
    '  - region "Sidebar" [ref=e6]',
    '    - button "New chat" [ref=e7]',
    '',
  ].join('\n'));
  assert.equal(refs.get('e3'), 12);
  assert.equal(axOutline(defaultAxNodes(), 2).outline.split('\n').filter(Boolean).length, 2);
  const within = axOutline(defaultAxNodes(), 200, 30);
  assert.match(within.outline, /^- region "Sidebar" \[ref=e1\]\n {2}- button "New chat" \[ref=e2\]\n$/);
  assert.equal(within.refs.get('e2'), 31);
  // Quotes/newlines in names cannot break the line grammar (§4.1).
  const messy = axOutline([
    { nodeId: '1', role: { value: 'button' }, name: { value: 'Say "hi"\nnow' }, backendDOMNodeId: 5, childIds: [] },
  ], 200);
  assert.equal(messy.outline, `- button "Say 'hi' now" [ref=e1]\n`);

  assert.deepEqual(keySpec('Enter'), { key: 'Enter', code: 'Enter', vk: 13, text: '\r' });
  assert.deepEqual(keySpec('Shift+Tab'), { key: 'Tab', code: 'Tab', vk: 9, modifiers: 8 });
  assert.equal(keySpec('a').code, 'KeyA');
  assert.equal(keySpec('5').code, 'Digit5');
  assert.equal(keySpec('PageDown').vk, 34);
  for (const bad of ['F5', 'Space', 'A', 'Ctrl+A', '', 13]) {
    assert.throws(() => keySpec(bad), (e) => e.code === 'invalid_params');
  }
  assert.ok(clickPointOnScreen(100, 200, 1280, 800));
  assert.ok(!clickPointOnScreen(100, 900, 1280, 800));
  assert.ok(!clickPointOnScreen(Number.NaN, 100, 1280, 800));
  // Extension-side caps from protocol §4 (upload is 120 s in the doc).
  assert.equal(METHOD_TIMEOUTS_MS.snapshot, 60_000);
  assert.equal(METHOD_TIMEOUTS_MS.click, 60_000);
  assert.equal(METHOD_TIMEOUTS_MS.press, 30_000);
  assert.equal(METHOD_TIMEOUTS_MS.fill, 60_000);
  assert.equal(METHOD_TIMEOUTS_MS.upload, 120_000);
  assert.equal(METHOD_TIMEOUTS_MS.recover_runtime, 45_000);
  assert.equal(PROTO_VERSION, 3);
});

await test('snapshot attach + outline/maxItems/within, idle detach, stale_ref', async () => {
  const { timers, adapter, req, attachEvents, connection } = await makeStage3();
  const snap = await req('snapshot', { site: 'muse' });
  assert.match(snap.outline, /- heading "Welcome" \[level=1\] \[ref=e2\]/);
  assert.deepEqual(adapter.dbg('attach'), [{ tabId: 11 }]);
  assert.deepEqual(attachEvents(), [{ site: 'muse', attached: true }]);
  assert.deepEqual((await req('status')).attachedSites, ['muse']);

  const truncated = await req('snapshot', { site: 'muse', maxItems: 2 });
  assert.equal(truncated.outline.split('\n').filter(Boolean).length, 2);
  assert.equal(adapter.dbg('attach').length, 1, 'one attach reused across the flow');

  const within = await req('snapshot', { site: 'muse', within: '#sidebar' });
  assert.match(within.outline, /^- region "Sidebar"/);
  assert.ok(!within.outline.includes('Projects'), 'within outputs only the subtree');
  await assert.rejects(req('snapshot', { site: 'muse', within: '#missing' }), (e) => e.code === 'invalid_params');
  await assert.rejects(req('snapshot', { site: 'muse', maxItems: 0 }), (e) => e.code === 'invalid_params');

  // Idle detach: eval counts as activity and resets the timer (§6).
  await timers.advance(4000);
  await req('eval', { site: 'muse', expression: '1+1' });
  await timers.advance(4000);
  assert.ok(adapter.dbgAttached.has(11), 'eval reset the idle timer');
  await timers.advance(1000);
  assert.ok(!adapter.dbgAttached.has(11), 'detached after full idle interval');
  assert.deepEqual(attachEvents().at(-1), { site: 'muse', attached: false, reason: 'idle_detach' });
  assert.deepEqual((await req('status')).attachedSites, []);

  // Refs die with the attach; clicking one must not re-attach to fail.
  const attaches = adapter.dbg('attach').length;
  await assert.rejects(req('click', { site: 'muse', ref: 'e2' }), (e) => e.code === 'stale_ref');
  assert.equal(adapter.dbg('attach').length, attaches);
  connection.stop();
});

await test('idle detach never fires mid-request', async () => {
  const { timers, adapter, req, connection } = await makeStage3();
  // Even the first attach (session created mid-request) must not
  // idle-detach while its own snapshot is still running.
  let releaseGate;
  adapter.axGate = new Promise((r) => { releaseGate = r; });
  const pending = req('snapshot', { site: 'muse' });
  await flush();
  await timers.advance(30_000); // past idle, under the 60 s method cap
  assert.ok(adapter.dbgAttached.has(11), 'in-flight request holds the attach');
  releaseGate();
  adapter.axGate = null;
  await pending;
  await timers.advance(5000);
  assert.ok(!adapter.dbgAttached.has(11), 'idle timer runs from request end');
  connection.stop();
});

await test('click: trusted coords, covered/hidden/outside, DOM fallback', async () => {
  const { adapter, req, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });

  // Ref click: scroll + box centre (110,60) + move/press/release.
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {});
  assert.deepEqual(adapter.dbg('DOM.scrollIntoViewIfNeeded').at(-1), { backendNodeId: 12 });
  assert.deepEqual(
    adapter.dbg('Input.dispatchMouseEvent').map((p) => [p.type, p.x, p.y]),
    [['mouseMoved', 110, 60], ['mousePressed', 110, 60], ['mouseReleased', 110, 60]],
  );

  // Selector click resolves through DOM.querySelector + describeNode.
  adapter.selectors.set('#send', { nodeId: 902, backend: 9020 });
  assert.deepEqual(await req('click', { site: 'muse', selector: '#send' }), {});
  assert.deepEqual(adapter.dbg('DOM.getBoxModel').at(-1), { backendNodeId: 9020 });

  // Occlusion / visibility / viewport failures are not_actionable (§9).
  adapter.clickProbe = 'covered';
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'not_actionable' && /covered/.test(e.message));
  adapter.clickProbe = 'hidden';
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'not_actionable' && /hidden/.test(e.message));
  adapter.clickProbe = 'ok';
  adapter.boxQuads.set(12, 'hidden');
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'not_actionable' && /hidden/.test(e.message));
  adapter.boxQuads.set(12, [60, 900, 160, 900, 160, 940, 60, 940]); // below the fold
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'not_actionable' && /hidden/.test(e.message));
  adapter.boxQuads.delete(12);

  // CDP mouse failure before press -> DOM click fallback, via:"dom".
  adapter.mouseError = new Error('Input.dispatchMouseEvent failed');
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), { via: 'dom' });
  assert.deepEqual(adapter.domClicks, [12]);
  adapter.mouseError = null;

  await assert.rejects(req('click', { site: 'muse', ref: 'e99' }), (e) => e.code === 'stale_ref');
  await assert.rejects(req('click', { site: 'muse', ref: 'e3', selector: '#send' }), (e) => e.code === 'invalid_params');
  await assert.rejects(req('click', { site: 'muse', selector: '#missing' }), (e) => e.code === 'invalid_params');
  await assert.rejects(req('click', { site: 'muse' }), (e) => e.code === 'invalid_params');
  connection.stop();
});

await test('press: focus, key codes, body/no-target, invalid keys', async () => {
  const { adapter, req, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });

  assert.deepEqual(await req('press', { site: 'muse', selector: '#composer', key: 'Enter' }), {});
  assert.deepEqual(adapter.dbg('DOM.focus').at(-1), { backendNodeId: 9010 });
  assert.deepEqual(adapter.dbg('Input.dispatchKeyEvent').slice(-2), [
    { type: 'keyDown', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13, text: '\r' },
    { type: 'keyUp', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 },
  ]);

  await req('press', { site: 'muse', ref: 'e4', key: 'Shift+Tab' });
  assert.deepEqual(adapter.dbg('DOM.focus').at(-1), { backendNodeId: 13 });
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').at(-2).modifiers, 8);
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').at(-2).key, 'Tab');

  await req('press', { site: 'muse', key: 'a' });
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').at(-2).code, 'KeyA');
  await req('press', { site: 'muse', key: '5' });
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').at(-2).code, 'Digit5');

  // selector "body" never focuses (§4).
  const focusCalls = adapter.dbg('DOM.focus').length;
  await req('press', { site: 'muse', selector: 'body', key: 'Escape' });
  assert.equal(adapter.dbg('DOM.focus').length, focusCalls);

  // Unresolvable selector (composer not mounted / unparseable) must not
  // block the key (§4 "可解析则先 focus"); stale ref still fails below.
  assert.deepEqual(await req('press', { site: 'muse', selector: '#not-mounted', key: 'Enter' }), {});
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').at(-2).key, 'Enter');
  assert.deepEqual(await req('press', { site: 'muse', selector: '>>>bad', key: 'Escape' }), {});
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').at(-2).key, 'Escape');

  const keyCalls = adapter.dbg('Input.dispatchKeyEvent').length;
  await assert.rejects(req('press', { site: 'muse', key: 'F5' }), (e) => e.code === 'invalid_params');
  await assert.rejects(req('press', { site: 'muse', ref: 'e99', key: 'Enter' }), (e) => e.code === 'stale_ref');
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').length, keyCalls, 'no key dispatched on failure');
  connection.stop();
});

await test('fill: insertText verbatim + submit Enter, force/editable rules; upload', async () => {
  const { timers, adapter, req, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });

  assert.deepEqual(
    await req('fill', { site: 'muse', selector: '#composer', value: 'line1\nline2', submit: true, force: false }),
    {},
  );
  assert.deepEqual(adapter.dbg('Input.insertText').at(-1), { text: 'line1\nline2' });
  assert.deepEqual(adapter.dbg('Input.dispatchKeyEvent').slice(-2), [
    { type: 'keyDown', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13, text: '\r' },
    { type: 'keyUp', key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 },
  ]);

  // No submit -> no Enter.
  const keyCalls = adapter.dbg('Input.dispatchKeyEvent').length;
  await req('fill', { site: 'muse', ref: 'e4', value: 'hi', submit: false, force: false });
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').length, keyCalls);

  // Hidden target: rejected without force, allowed with force (§4).
  adapter.fillProbeState = { editable: true, readOnly: false, disabled: false, visible: false };
  await assert.rejects(
    req('fill', { site: 'muse', selector: '#composer', value: 'x', submit: false, force: false }),
    (e) => e.code === 'not_actionable' && /hidden/.test(e.message),
  );
  // force replaces existing content: select-all + Backspace before insert.
  const callsBeforeForce = adapter.dbgCalls.length;
  await req('fill', { site: 'muse', selector: '#composer', value: 'x', submit: false, force: true });
  assert.deepEqual(adapter.selectAllCalls, [9010]);
  const forceSeq = adapter.dbgCalls.slice(callsBeforeForce)
    .map(([m, p]) => (m === 'Input.dispatchKeyEvent' ? `${m}:${p.key}` : m));
  assert.ok(forceSeq.indexOf('Input.dispatchKeyEvent:Backspace') >= 0
    && forceSeq.indexOf('Input.dispatchKeyEvent:Backspace') < forceSeq.indexOf('Input.insertText'),
  'Backspace dispatched before insertText under force');
  // Non-force fill does not clear.
  adapter.fillProbeState = { editable: true, readOnly: false, disabled: false, visible: true };
  await req('fill', { site: 'muse', selector: '#composer', value: 'y', submit: false, force: false });
  assert.deepEqual(adapter.selectAllCalls, [9010], 'no select-all without force');

  // Not editable / readOnly fails even with force.
  adapter.fillProbeState = { editable: false, readOnly: false, disabled: false, visible: true };
  await assert.rejects(
    req('fill', { site: 'muse', selector: '#composer', value: 'x', submit: false, force: true }),
    (e) => e.code === 'not_actionable',
  );
  adapter.fillProbeState = { editable: true, readOnly: true, disabled: false, visible: true };
  await assert.rejects(
    req('fill', { site: 'muse', selector: '#composer', value: 'x', submit: false, force: true }),
    (e) => e.code === 'not_actionable',
  );
  adapter.fillProbeState = { editable: true, readOnly: false, disabled: false, visible: true };
  await assert.rejects(req('fill', { site: 'muse', selector: '#composer', value: 42 }), (e) => e.code === 'invalid_params');

  // Upload: default selector, nodeId resolution, absolute paths only.
  assert.deepEqual(await req('upload', { site: 'muse', files: ['C:\\tmp\\a.png', 'D:\\b.txt'] }), {});
  assert.deepEqual(adapter.dbg('DOM.setFileInputFiles').at(-1), { files: ['C:\\tmp\\a.png', 'D:\\b.txt'], nodeId: 900 });
  adapter.selectors.set('#file2', { nodeId: 903, backend: 9030 });
  await req('upload', { site: 'muse', files: ['/tmp/a.png'], selector: '#file2' });
  assert.deepEqual(adapter.dbg('DOM.setFileInputFiles').at(-1), { files: ['/tmp/a.png'], nodeId: 903 });
  await assert.rejects(req('upload', { site: 'muse', files: ['relative.png'] }), (e) => e.code === 'invalid_params');
  await assert.rejects(req('upload', { site: 'muse', files: [] }), (e) => e.code === 'invalid_params');

  // No input yet (hark creates it on demand): click attach button via
  // MAIN-world eval, wait 800 ms, query again.
  adapter.selectors.delete('input[type=file]');
  adapter.evalImpl = async (tabId, expression) => {
    if (expression.includes('Attach file')) {
      adapter.selectors.set('input[type=file]', { nodeId: 904, backend: 9040 });
      return true;
    }
    return { tabId, expression };
  };
  const evalsBefore = adapter.evalCalls.length;
  const uploadPending = req('upload', { site: 'muse', files: ['/tmp/a.png'] });
  await flush();
  assert.ok(adapter.evalCalls.length > evalsBefore
    && adapter.evalCalls.at(-1)[1].includes('Add attachment'), 'attach button clicked');
  await timers.advance(800);
  assert.deepEqual(await uploadPending, {});
  assert.deepEqual(adapter.dbg('DOM.setFileInputFiles').at(-1), { files: ['/tmp/a.png'], nodeId: 904 });

  // Still nothing after the fallback click: invalid_params.
  const missingPending = req('upload', { site: 'muse', files: ['/tmp/a.png'], selector: '#missing' });
  const missingAssert = assert.rejects(missingPending, (e) => e.code === 'invalid_params');
  await flush();
  await timers.advance(800);
  await missingAssert;
  connection.stop();
});

await test('cross-machine upload: chunked content assembled in page (protocol §4)', async () => {
  const { adapter, req, connection, tabs } = await makeStage3();
  // Run the injected expressions for real against page stubs.
  const input = { files: null, events: [], dispatchEvent(e) { this.events.push(e.type); return true; } };
  globalThis.window = globalThis;
  globalThis.document = { querySelector: (sel) => (sel === 'input[type=file]' ? input : null) };
  globalThis.DataTransfer = class { constructor() { this.items = { add: (f) => this._f.push(f) }; this._f = []; } get files() { return this._f; } };
  adapter.evalImpl = async (tabId, expression) => eval(expression);
  try {
    const data = Buffer.from('hello cross-machine upload');
    const b64 = data.toString('base64');
    const { uploadId } = await req('upload_begin', {
      site: 'muse', files: [{ name: 'a.txt', size: data.length, type: 'text/plain' }],
    });
    assert.ok(uploadId);
    // Out-of-order chunk refused; sequential chunks accepted; a repeat of a
    // covered chunk is a no-op (hub retry after a lost response).
    await assert.rejects(
      req('upload_chunk', { site: 'muse', uploadId, fileIndex: 0, offset: 5, data: b64 }),
      (e) => e.code === 'invalid_params',
    );
    const half = Math.floor(data.length / 2);
    assert.deepEqual(
      await req('upload_chunk', { site: 'muse', uploadId, fileIndex: 0, offset: 0, data: data.subarray(0, half).toString('base64') }),
      { received: half },
    );
    assert.deepEqual(
      await req('upload_chunk', { site: 'muse', uploadId, fileIndex: 0, offset: 0, data: data.subarray(0, half).toString('base64') }),
      { received: half },
    );
    // Commit before complete refused.
    await assert.rejects(req('upload_commit', { site: 'muse', uploadId }), (e) => e.code === 'invalid_params');
    await req('upload_chunk', { site: 'muse', uploadId, fileIndex: 0, offset: half, data: data.subarray(half).toString('base64') });
    assert.deepEqual(await req('upload_commit', { site: 'muse', uploadId }), {});
    assert.equal(input.files.length, 1);
    assert.equal(input.files[0].name, 'a.txt');
    assert.equal(input.files[0].type, 'text/plain', 'MIME type carried into the page File');
    assert.equal(await input.files[0].text(), 'hello cross-machine upload');
    assert.deepEqual(input.events, ['input', 'change']);
    // Oversized declarations refused at begin.
    await assert.rejects(
      req('upload_begin', { site: 'muse', files: [{ name: 'big', size: 33 * 1024 * 1024 }] }),
      (e) => e.code === 'invalid_params',
    );
    // Abort clears page state.
    const second = await req('upload_begin', { site: 'muse', files: [{ name: 'b.txt', size: 1 }] });
    await req('upload_abort', { site: 'muse', uploadId: second.uploadId });
    assert.equal(globalThis.__abUpload[second.uploadId], undefined);
    // Malformed base64 (padding mid-string) is invalid_params, not internal.
    const third = await req('upload_begin', { site: 'muse', files: [{ name: 'c.txt', size: 4 }] });
    await assert.rejects(
      req('upload_chunk', { site: 'muse', uploadId: third.uploadId, fileIndex: 0, offset: 0, data: 'T===' }),
      (e) => e.code === 'invalid_params',
    );
    // Alarm sweep removes expired assemblies from the page; disconnect
    // abort removes everything in flight (§4 cleanup).
    tabs.debugger.uploads.get(third.uploadId).expires = 0;
    assert.equal(await tabs.sweepUploads(), 1);
    assert.equal(globalThis.__abUpload[third.uploadId], undefined, 'swept from page');
    const fourth = await req('upload_begin', { site: 'muse', files: [{ name: 'd.txt', size: 1 }] });
    assert.equal(await tabs.abortAllUploads(), 1);
    assert.equal(globalThis.__abUpload[fourth.uploadId], undefined, 'aborted from page on disconnect');
  } finally {
    delete globalThis.window; delete globalThis.document; delete globalThis.DataTransfer;
    delete globalThis.__abUpload;
  }
  connection.stop();
});

await test('debugger_busy, external detach, release/navigation/tab-gone reasons', async () => {
  const { adapter, req, attachEvents, tabs, connection } = await makeStage3();

  // DevTools holds the tab: debugger_busy with the close-DevTools hint,
  // and the eval path is unaffected (§6).
  adapter.dbgAttachError = new Error('Another debugger is already attached to the tab with id: 11.');
  await assert.rejects(req('snapshot', { site: 'muse' }),
    (e) => e.code === 'debugger_busy' && /DevTools/.test(e.message));
  assert.deepEqual(await req('eval', { site: 'muse', expression: '1+1' }), { value: { tabId: 11, expression: '1+1' } });
  adapter.dbgAttachError = null;

  // DevTools takeover mid-attach: mapped reason, refs stale afterwards.
  await req('snapshot', { site: 'muse' });
  tabs.onDebuggerDetach(11, 'replaced_with_devtools');
  await flush();
  assert.deepEqual(attachEvents().at(-1), { site: 'muse', attached: false, reason: 'devtools' });
  assert.deepEqual((await req('status')).attachedSites, []);
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }), (e) => e.code === 'stale_ref');

  // User cancel on the infobar.
  await req('snapshot', { site: 'muse' });
  tabs.onDebuggerDetach(11, 'canceled_by_user');
  await flush();
  assert.deepEqual(attachEvents().at(-1), { site: 'muse', attached: false, reason: 'canceled_by_user' });

  await assert.rejects(req('snapshot', { site: 'muse' }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  await tabs.resumeDebuggerTab(11);

  // Navigation kills refs but keeps the attach (§6).
  await req('snapshot', { site: 'muse' });
  await tabs.onTabNavigated(11, 'https://muse.ai/thread/2');
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }), (e) => e.code === 'stale_ref');
  assert.ok(adapter.dbgAttached.has(11), 'attach survives navigation');
  await req('snapshot', { site: 'muse' });
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {});

  // Hub release detaches with reason release.
  await req('release', { site: 'muse' });
  assert.deepEqual(attachEvents().at(-1), { site: 'muse', attached: false, reason: 'release' });
  assert.ok(!adapter.dbgAttached.has(11));

  // Claim tab closed by the user: tab_gone.
  await req('claim', { site: 'muse', tabId: 11 });
  await req('snapshot', { site: 'muse' });
  await adapter.removeTab(11);
  await tabs.onTabRemoved(11);
  await flush();
  assert.deepEqual(attachEvents().at(-1), { site: 'muse', attached: false, reason: 'tab_gone' });
  connection.stop();
});

await test('P0-6: off-site navigation mid-operation aborts before the irreversible CDP action', async () => {
  const { adapter, req, attachEvents, tabs, connection } = await makeStage3();
  // Simulate the browser navigating the claim tab off-site at an exact
  // point inside an operation: tab URL flips and onBeforeNavigate fires
  // (its synchronous prologue must invalidate claim + session at once).
  const navOffSite = () => {
    adapter.tabs.get(11).url = 'https://example.com/';
    void tabs.onBeforeNavigate(11, 'https://example.com/');
  };
  const onceHook = (method, fn) => adapter.dbgHooks.set(method, (params) => {
    adapter.dbgHooks.delete(method);
    fn(params);
  });
  const reset = async () => {
    adapter.tabs.get(11).url = 'https://muse.ai/thread/1';
    await req('claim', { site: 'muse', tabId: 11 });
    await req('snapshot', { site: 'muse' });
  };
  const presses = () => adapter.dbg('Input.dispatchMouseEvent').filter((p) => p.type === 'mousePressed').length;

  // Click: navigation between probe and mousePressed.
  await reset();
  onceHook('Runtime.callFunctionOn', navOffSite); // the click probe
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'tab_gone', 'click aborted after off-site navigation');
  assert.equal(presses(), 0, 'no mousePressed on the foreign page');
  assert.deepEqual(adapter.domClicks, [], 'no DOM fallback click either');
  await flush();
  assert.ok(!adapter.dbgAttached.has(11), 'session detached after off-site navigation');
  assert.equal(tabs.claims.get('muse'), undefined, 'claim dropped');
  assert.deepEqual(attachEvents().at(-1), { site: 'muse', attached: false, reason: 'release' });

  // Click probe itself rejected by the navigation kill: the DOM
  // fallback path must not click the foreign page.
  await reset();
  onceHook('Runtime.callFunctionOn', () => { navOffSite(); throw new Error('probe boom'); });
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'tab_gone', 'DOM fallback aborted after off-site navigation');
  assert.deepEqual(adapter.domClicks, []);
  assert.equal(presses(), 0);

  // Fill: navigation between focus and insertText.
  await reset();
  const inserts = adapter.dbg('Input.insertText').length;
  onceHook('DOM.focus', navOffSite);
  await assert.rejects(req('fill', { site: 'muse', selector: '#composer', value: 'secret' }),
    (e) => e.code === 'tab_gone', 'fill aborted after off-site navigation');
  assert.equal(adapter.dbg('Input.insertText').length, inserts, 'no insertText on the foreign page');

  // Upload: navigation between selector resolution and setFileInputFiles.
  await reset();
  const fileSets = adapter.dbg('DOM.setFileInputFiles').length;
  onceHook('DOM.querySelector', navOffSite);
  await assert.rejects(req('upload', { site: 'muse', files: ['/tmp/a.png'] }),
    (e) => e.code === 'tab_gone', 'upload aborted after off-site navigation');
  assert.equal(adapter.dbg('DOM.setFileInputFiles').length, fileSets, 'no files handed to the foreign page');

  // Press: navigation between focus and keyDown.
  await reset();
  const keys = adapter.dbg('Input.dispatchKeyEvent').length;
  onceHook('DOM.focus', navOffSite);
  await assert.rejects(req('press', { site: 'muse', selector: '#composer', key: 'Enter' }),
    (e) => e.code === 'tab_gone', 'press aborted after off-site navigation');
  assert.equal(adapter.dbg('Input.dispatchKeyEvent').length, keys, 'no keyDown on the foreign page');

  // Snapshot: navigation while the AX tree is in flight; the foreign
  // page's outline must not be returned and no refs installed.
  adapter.tabs.get(11).url = 'https://muse.ai/thread/1';
  await req('claim', { site: 'muse', tabId: 11 });
  let releaseGate;
  adapter.axGate = new Promise((r) => { releaseGate = r; });
  const pending = req('snapshot', { site: 'muse' });
  await flush();
  navOffSite();
  releaseGate();
  adapter.axGate = null;
  await assert.rejects(pending, (e) => e.code === 'tab_gone',
    'snapshot aborted after off-site navigation');
  await flush();
  assert.ok(!adapter.dbgAttached.has(11));

  // Navigation while the attach IPC itself is in flight: the attach
  // must not resurrect a session on the foreign page or leak.
  adapter.tabs.get(11).url = 'https://muse.ai/thread/1';
  await req('claim', { site: 'muse', tabId: 11 });
  let releaseAttach;
  adapter.dbgAttachGate = new Promise((r) => { releaseAttach = r; });
  const attaching = req('snapshot', { site: 'muse' });
  await flush();
  navOffSite();
  adapter.dbgAttachGate = null;
  releaseAttach();
  await assert.rejects(attaching, (e) => e.code === 'tab_gone',
    'attach aborted after off-site navigation');
  await flush();
  assert.ok(!adapter.dbgAttached.has(11), 'no leaked attach on the foreign page');
  assert.equal(tabs.debugger.sessions.get('muse'), undefined);
  connection.stop();
});

await test('P0-6: in-site navigation aborts the operation but keeps attach/claim; same-document and redundant reports do not', async () => {
  const { adapter, hub, req, tabs, connection } = await makeStage3();
  const onceHook = (method, fn) => adapter.dbgHooks.set(method, (params) => {
    adapter.dbgHooks.delete(method);
    fn(params);
  });
  const presses = () => adapter.dbg('Input.dispatchMouseEvent').filter((p) => p.type === 'mousePressed').length;

  // In-site document navigation between probe and press: generation
  // moved, so the press aborts — but attach and claim survive (§6,
  // recovery reload / keepAttached depend on this), and a fresh
  // snapshot+click on the new document works on the same attach.
  await req('snapshot', { site: 'muse' });
  const attaches = adapter.dbg('attach').length;
  onceHook('Runtime.callFunctionOn', () => {
    adapter.tabs.get(11).url = 'https://muse.ai/thread/2';
    void tabs.onTabNavigated(11, 'https://muse.ai/thread/2', { phase: 'committed' });
  });
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'tab_gone', 'click aborted after in-site navigation');
  assert.equal(presses(), 0, 'no press into the new document at old coordinates');
  await flush();
  assert.ok(adapter.dbgAttached.has(11), 'attach survives in-site navigation');
  assert.equal(tabs.claims.get('muse'), 11, 'claim survives in-site navigation');
  await req('snapshot', { site: 'muse' });
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {});
  assert.equal(adapter.dbg('attach').length, attaches, 'same attach reused after in-site navigation');
  assert.equal(presses(), 1);

  // Same-document (pushState) navigation mid-click: generation and refs
  // stay valid, the click proceeds (muse thread switches).
  await req('snapshot', { site: 'muse' });
  onceHook('Runtime.callFunctionOn', () => {
    adapter.tabs.get(11).url = 'https://muse.ai/thread/3';
    void tabs.onTabNavigated(11, 'https://muse.ai/thread/3', { sameDocument: true });
  });
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {},
    'pushState navigation does not abort the click');
  assert.equal(presses(), 2);

  // Redundant tabs.onUpdated report landing after onCommitted for the
  // same navigation must not bump the generation or stale refs.
  adapter.tabs.get(11).url = 'https://muse.ai/thread/4';
  await tabs.onDocumentCommitted(11, 'https://muse.ai/thread/4');
  await req('snapshot', { site: 'muse' });
  await tabs.onTabNavigated(11, 'https://muse.ai/thread/4', { phase: 'updated' });
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {},
    'late onUpdated duplicate does not stale refs');

  // In-site navigation during a snapshot aborts it (generation check on
  // return) without detaching.
  let releaseGate;
  adapter.axGate = new Promise((r) => { releaseGate = r; });
  const pending = req('snapshot', { site: 'muse' });
  await flush();
  adapter.tabs.get(11).url = 'https://muse.ai/thread/5';
  void tabs.onTabNavigated(11, 'https://muse.ai/thread/5', { phase: 'committed' });
  releaseGate();
  adapter.axGate = null;
  await assert.rejects(pending, (e) => e.code === 'tab_gone',
    'snapshot aborted after in-site navigation');
  assert.ok(adapter.dbgAttached.has(11), 'attach survives snapshot abort');

  // onBeforeNavigate invalidates synchronously: claim, session and refs
  // are gone in the same tick, before the async cleanup resolves, and
  // the later committed report does not emit a second tab closed.
  await req('snapshot', { site: 'muse' });
  const session = tabs.debugger.sessions.get('muse');
  assert.ok(session.refs.size > 0);
  const closedBefore = hub.eventsNamed('tab').filter((e) => e.params.change === 'closed').length;
  adapter.tabs.get(11).url = 'https://example.com/';
  const cleanup = tabs.onBeforeNavigate(11, 'https://example.com/');
  assert.equal(tabs.claims.get('muse'), undefined, 'claim invalidated synchronously');
  assert.equal(tabs.debugger.sessions.get('muse'), undefined, 'session invalidated synchronously');
  assert.equal(session.dead, true);
  assert.equal(session.refs.size, 0, 'refs cleared synchronously');
  await cleanup;
  await flush();
  assert.ok(!adapter.dbgAttached.has(11), 'detach completed');
  await tabs.onDocumentCommitted(11, 'https://example.com/');
  await flush();
  const closedAfter = hub.eventsNamed('tab').filter((e) => e.params.change === 'closed').length;
  assert.equal(closedAfter - closedBefore, 1, 'exactly one tab closed for the off-site navigation');
  connection.stop();
});

// ---- stage 4: page-event observer (protocol §5) ----

// Run the real injected classic scripts under node:vm with a fake DOM /
// chrome surface, so the shipped files are what gets tested.
function loadPageScript(file, sandbox) {
  const code = readFileSync(new URL(`../src/${file}`, import.meta.url), 'utf8');
  vm.runInNewContext(code, sandbox, { filename: file });
}

function fakeWindow(origin, pathname) {
  const listeners = new Map();
  const win = {
    location: { origin, pathname },
    posts: [],
    addEventListener(type, fn) {
      if (!listeners.has(type)) listeners.set(type, new Set());
      listeners.get(type).add(fn);
    },
    removeEventListener(type, fn) { listeners.get(type)?.delete(fn); },
    postMessage(data, targetOrigin) { win.posts.push([data, targetOrigin]); },
    dispatch(type, event) { for (const fn of [...(listeners.get(type) || [])]) fn(event); },
    listenerCount(type) { return listeners.get(type)?.size || 0; },
  };
  return win;
}

function makeObserverPage(timers) {
  const page = {
    messages: [{ id: 'm1', text: 'hello' }],
    buttons: [{ label: 'Send', disabled: false }],
    typing: false,
    read: false,
    askButtons: null, // null: no ask row; else [{label, disabled}]
    sidebarCards: [], // data-message-id outside [role=log] (preview cards)
  };
  const el = (attrs, text, extra = {}) => ({
    textContent: text,
    disabled: !!extra.disabled,
    getAttribute: (name) => attrs[name] ?? null,
    querySelectorAll: (sel) => (sel === 'button' ? (extra.buttons || []) : []),
  });
  const buttonEl = (b) => el({ 'aria-label': b.label }, b.label, { disabled: b.disabled });
  const document = {
    documentElement: {},
    addEventListener() {},
    querySelector(sel) {
      return sel.includes('typing-indicator') && page.typing ? el({}, '') : null;
    },
    querySelectorAll(sel) {
      if (sel.includes('data-message-id')) {
        const rows = sel.includes('[role="log"]')
          ? page.messages
          : [...page.messages, ...page.sidebarCards];
        return rows.map((m) => el({ 'data-message-id': m.id }, m.text));
      }
      if (sel.includes('data-bubble-id')) return [];
      if (sel === 'button') return page.buttons.map(buttonEl);
      if (sel.includes('[role="status"]')) return page.read ? [el({}, 'Read')] : [];
      if (sel.includes('data-entry-kind')) {
        return page.askButtons
          ? [el({}, '', { buttons: page.askButtons.map(buttonEl) })]
          : [];
      }
      return [];
    },
  };
  const win = fakeWindow('https://muse.ai', '/thread/1');
  let mutationCb = null;
  const observeOpts = [];
  class FakeMutationObserver {
    constructor(cb) { mutationCb = cb; }
    observe(target, opts) { observeOpts.push(opts); }
    disconnect() { mutationCb = null; }
  }
  const sandbox = {
    window: win,
    document,
    location: win.location,
    MutationObserver: FakeMutationObserver,
    setTimeout: timers.setTimeout,
    clearTimeout: timers.clearTimeout,
    setInterval: timers.setInterval,
    clearInterval: timers.clearInterval,
  };
  return {
    page,
    win,
    observeOpts,
    // Mirrors the adapter: seed the generation, then inject the file.
    install: (generation) => {
      if (generation !== undefined) win.__abPageGeneration = generation;
      loadPageScript('page-observer.js', sandbox);
    },
    mutate: () => mutationCb?.(),
    kinds: () => win.posts.map(([data]) => data.kind),
    stop: () => win.dispatch('message', {
      source: win, origin: 'https://muse.ai', data: { __abPageObserverStop: 1 },
    }),
    keepalive: () => win.dispatch('message', {
      source: win, origin: 'https://muse.ai', data: { __abKeepalive: 1 },
    }),
  };
}

await test('observer: fingerprint gate, 200ms coalescing, kind判定, stop/reinstall', async () => {
  const timers = new FakeTimers();
  const { page, win, install, mutate, kinds, stop } = makeObserverPage(timers);
  install();

  // No fingerprint change -> no event, however many mutations.
  mutate(); mutate();
  await timers.advance(200);
  assert.deepEqual(kinds(), []);

  // A data-message-id card outside [role=log] growing is not transcript
  // activity (fingerprint scopes to the log first, PR #8 review).
  page.sidebarCards.push({ id: 'card1', text: 'preview' });
  mutate();
  await timers.advance(200);
  assert.deepEqual(kinds(), [], 'sidebar card outside role=log ignored');

  // Streaming growth + a new row inside one window coalesce into a
  // single transcript event at the trailing edge.
  page.messages[0].text = 'hello world, streaming';
  mutate();
  await timers.advance(100);
  page.messages.push({ id: 'm2', text: 'next' });
  mutate(); mutate();
  await timers.advance(99);
  assert.deepEqual(kinds(), [], 'nothing before the 200ms window closes');
  await timers.advance(1);
  assert.deepEqual(kinds(), ['transcript']);
  // (field-wise: vm-realm objects fail deepStrictEqual prototype checks)
  assert.equal(win.posts[0][0].__abPageEvent, 1);
  assert.equal(win.posts[0][1], 'https://muse.ai');

  // Activity markers: typing chip, then stop button replacing it.
  page.typing = true;
  mutate();
  await timers.advance(200);
  page.typing = false;
  page.buttons = [{ label: 'Stop generating', disabled: false }];
  mutate();
  await timers.advance(200);
  assert.deepEqual(kinds(), ['transcript', 'activity', 'activity']);

  // Ask row with an enabled button -> activity; answered (disabled) -> activity.
  page.buttons = [{ label: 'Send', disabled: false }];
  page.askButtons = [{ label: 'Allow', disabled: false }];
  mutate();
  await timers.advance(200);
  page.askButtons = [{ label: 'Allow', disabled: true }];
  mutate();
  await timers.advance(200);
  // Read status -> activity.
  page.askButtons = null;
  page.read = true;
  mutate();
  await timers.advance(200);
  assert.deepEqual(kinds().slice(3), ['activity', 'activity', 'activity']);

  // Pathname change wins over a simultaneous transcript change.
  win.location.pathname = '/thread/2';
  page.messages = [{ id: 'm9', text: 'other thread' }];
  mutate();
  await timers.advance(200);
  assert.equal(kinds().at(-1), 'navigated');

  // Repeat injection into the same document is a no-op (one observer).
  install();
  page.messages[0].text = 'other thread, longer';
  mutate();
  await timers.advance(200);
  assert.equal(kinds().filter((k) => k === 'transcript').length, 2);

  // Stop disconnects; a later re-claim reinstalls with a fresh baseline.
  stop();
  page.messages[0].text = 'changed while stopped';
  mutate();
  await timers.advance(200);
  assert.equal(kinds().filter((k) => k === 'transcript').length, 2, 'stopped observer stays silent');
  install();
  mutate();
  await timers.advance(200);
  assert.equal(kinds().filter((k) => k === 'transcript').length, 2, 'reinstall baseline: no spurious event');
  page.messages.push({ id: 'm10', text: 'after reinstall' });
  mutate();
  await timers.advance(200);
  assert.equal(kinds().at(-1), 'transcript');
});

await test('bridge: forward valid, drop forged, stop/reinstall, offline drop', async () => {
  const win = fakeWindow('https://hark.com', '/chat');
  const sent = [];
  let runtimeListener = null;
  let sendImpl = async (msg) => { sent.push(msg); };
  const sandbox = {
    window: win,
    location: win.location,
    chrome: {
      runtime: {
        sendMessage: (msg) => sendImpl(msg),
        onMessage: {
          addListener: (fn) => { runtimeListener = fn; },
          removeListener: (fn) => { if (runtimeListener === fn) runtimeListener = null; },
        },
      },
    },
  };
  const install = () => loadPageScript('page-bridge.js', sandbox);
  const post = (data, overrides = {}) => win.dispatch('message', {
    source: win, origin: 'https://hark.com', data, ...overrides,
  });
  install();
  post({ __abPageEvent: 1, kind: 'transcript' });
  assert.equal(sent.length, 1);
  assert.equal(sent[0].type, 'ab-page-event');
  assert.equal(sent[0].kind, 'transcript');

  // Forged / junk posts are dropped here, before the SW.
  post({ __abPageEvent: 1, kind: 'activity' }, { origin: 'https://evil.example' });
  post({ __abPageEvent: 1, kind: 'activity' }, { source: {} });
  post({ __abPageEvent: 1, kind: 'bogus' });
  post({ kind: 'activity' });
  post(null);
  assert.equal(sent.length, 1);

  // Repeat injection does not double-forward.
  install();
  post({ __abPageEvent: 1, kind: 'activity' });
  assert.equal(sent.length, 2);

  // SW offline: rejection swallowed, event dropped not queued.
  sendImpl = async () => { throw new Error('no SW'); };
  post({ __abPageEvent: 1, kind: 'activity' });
  await flush();
  sendImpl = async (msg) => { sent.push(msg); };
  post({ __abPageEvent: 1, kind: 'activity' });
  assert.equal(sent.length, 3, 'only the post-recovery event arrives');

  // Stop: forwarded to the MAIN observer, bridge goes silent, reinstall works.
  runtimeListener({ type: 'ab-observer-stop' });
  assert.equal(win.posts.at(-1)[0].__abPageObserverStop, 1);
  assert.equal(win.posts.at(-1)[1], 'https://hark.com');
  post({ __abPageEvent: 1, kind: 'transcript' });
  assert.equal(sent.length, 3);
  install();
  post({ __abPageEvent: 1, kind: 'transcript' });
  assert.equal(sent.length, 4);

  // Extension context invalidated (sendMessage throws): bridge self-stops.
  sendImpl = () => { throw new Error('Extension context invalidated'); };
  post({ __abPageEvent: 1, kind: 'transcript' });
  sendImpl = async (msg) => { sent.push(msg); };
  post({ __abPageEvent: 1, kind: 'transcript' });
  assert.equal(sent.length, 4, 'self-stopped bridge stays silent');
});

await test('debugger cancel during attach blocks the late completion', async () => {
  const { adapter, req, tabs, connection } = await makeStage3();
  let releaseAttach;
  adapter.dbgAttachGate = new Promise((resolve) => { releaseAttach = resolve; });
  const pending = req('snapshot', { site: 'muse' });
  await flush();
  tabs.onDebuggerDetach(11, 'canceled_by_user');
  adapter.dbgAttachGate = null;
  releaseAttach();
  await assert.rejects(pending, (e) => e.code === DEBUGGER_PAUSED_CODE);
  assert.equal(adapter.dbgAttached.has(11), false, 'late attach cannot survive the cancel');
  assert.deepEqual((await req('status')).pausedDebuggerTabs.map((x) => x.tabId), [11]);
  connection.stop();
});

await test('debugger cancel pauses one tab until explicit resume; lifecycle and other tab stay independent', async () => {
  const { adapter, req, tabs, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });
  const attachedBeforeCancel = adapter.dbg('attach').length;
  tabs.onDebuggerDetach(11, 'canceled_by_user');
  await tabs.debuggerPausePersist;
  const restarted = new TabManager(adapter);
  await assert.rejects(restarted.claim({ site: 'muse', tabId: 11 }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  await assert.rejects(restarted.snapshot({ site: 'muse' }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  assert.equal((await restarted.tabsPayload()).find((t) => t.tabId === 11).debuggerPaused, true);
  assert.deepEqual((await req('status')).pausedDebuggerTabs, [{
    tabId: 11, site: 'muse',
  }]);
  for (const method of ['snapshot', 'reload']) {
    await assert.rejects(req(method, { site: 'muse' }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  }
  await assert.rejects(req('recover_runtime', {
    site: 'muse', reason: RUNTIME_RECOVERY_REASON, triggerCount: 1,
    probeExpression: 'probe-ok', probeAfterReloadExpression: 'probe-ok',
  }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  await assert.rejects(req('claim', { site: 'muse', tabId: 11 }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  assert.equal(adapter.dbg('attach').length, attachedBeforeCancel);

  adapter.tabs.set(12, { id: 12, url: 'https://hark.com/chat', title: 'Hark', active: false, lastAccessed: 0, windowId: 1 });
  await req('claim', { site: 'hark', tabId: 12 });
  await req('snapshot', { site: 'hark' });
  assert.ok(adapter.dbgAttached.has(12), 'a different tab remains unaffected');

  assert.deepEqual(await tabs.resumeDebuggerTab(11), { tabId: 11, resumed: true, site: 'muse' });
  assert.equal((await tabs.tabsPayload()).find((t) => t.tabId === 11).debuggerPaused, undefined);
  assert.deepEqual((await req('status')).pausedDebuggerTabs, []);
  await req('snapshot', { site: 'muse' });
  assert.ok(adapter.dbgAttached.has(11), 'explicit resume permits a later attach');

  tabs.onDebuggerDetach(11, 'canceled_by_user');
  await flush();
  await adapter.removeTab(11);
  await tabs.onTabRemoved(11);
  assert.deepEqual((await req('status')).pausedDebuggerTabs, [], 'closing a tab clears its pause');
  connection.stop();
});

await test('queued recovery and reload cannot follow a claim switch or run after abandonment', async () => {
  const { adapter, req, tabs, connection } = await makeStage3();
  const p = { site: 'muse', expectedTabId: 11, reason: RUNTIME_RECOVERY_REASON,
    triggerCount: 1, probeExpression: 'probe', probeAfterReloadExpression: 'probe' };
  adapter.tabs.set(12, { id: 12, url: 'https://muse.ai/', active: false, windowId: 1 });
  let reloads = 0;
  adapter.reloadTab = async () => { reloads++; };
  await req('claim', { site: 'muse', tabId: 12 });
  for (const method of ['reload', 'recover_runtime']) {
    await assert.rejects(req(method, p), (e) => e.code === 'claim_changed');
  }
  const ctx = { abandoned: false };
  const pending = tabs.reload({ site: 'muse', expectedTabId: 12 }, ctx);
  ctx.abandoned = true;
  await assert.rejects(pending, (e) => e.code === 'timeout');
  assert.equal(reloads, 0);
  assert.equal(adapter.dbg('attach').length, 0);
  connection.stop();
});

await test('a late probe and cooldown on A do not count as recovery of B', async () => {
  const { adapter, req, tabs, connection } = await makeStage3();
  let release, enter;
  const probing = new Promise((resolve) => { enter = resolve; });
  const gate = new Promise((resolve) => { release = resolve; });
  const p = { site: 'muse', reason: RUNTIME_RECOVERY_REASON, triggerCount: 1,
    probeExpression: 'probe', probeAfterReloadExpression: 'probe' };
  adapter.evalImpl = async () => { enter(); await gate; return { ok: true }; };
  const result = tabs.recoverRuntime(p);
  await probing;
  adapter.tabs.set(12, { id: 12, url: 'https://muse.ai/', active: false, windowId: 1 });
  await req('claim', { site: 'muse', tabId: 12 });
  release();
  await assert.rejects(result, (e) => e.code === 'claim_changed');
  const next = await tabs.recoverRuntime({ ...p, expectedTabId: 12 });
  assert.equal(next.recovered, true);
  assert.deepEqual(adapter.dbg('attach').map((c) => c.tabId), [11, 12]);
  connection.stop();
});

await test('late recovery probe after user cancellation never reloads or claims success', async () => {
  const { adapter, req, tabs, connection } = await makeStage3();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let entered;
  const probing = new Promise((resolve) => { entered = resolve; });
  let reloads = 0;
  adapter.evalImpl = async () => { entered(); await gate; return { ok: true }; };
  adapter.reloadTab = async () => { reloads++; };
  const result = req('recover_runtime', {
    site: 'muse', reason: RUNTIME_RECOVERY_REASON, triggerCount: 1,
    probeExpression: 'probe', probeAfterReloadExpression: 'probe',
  });
  await probing;
  tabs.onDebuggerDetach(11, 'canceled_by_user');
  release();
  await assert.rejects(result, (e) => e.code === DEBUGGER_PAUSED_CODE);
  assert.equal(reloads, 0);
  assert.equal(tabs.isDebuggerPaused(11), true);
  connection.stop();
});

await test('observer lifecycle: claim-only inject, commit re-inject, switch/release stop', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 71, url: 'https://muse.ai/thread/a' },
    { id: 72, url: 'https://muse.ai/thread/b' },
    { id: 73, url: 'https://hark.com/chat' },
  ]);
  const events = [];
  const tabs = new TabManager(adapter, {
    sendEvent: (event, params) => { events.push({ event, params }); return true; },
    timers,
    now: () => timers.now,
  });
  const pageEvents = () => events.filter((e) => e.event === 'page').map((e) => e.params);

  await tabs.claim({ site: 'muse', tabId: 71 });
  await observerIdle(tabs);
  assert.deepEqual(adapter.injectCalls, [71], 'only the claim tab is injected');
  await tabs.claim({ site: 'muse', tabId: 71 }); // hub re-claim after tabs event
  await observerIdle(tabs);
  assert.deepEqual(adapter.injectCalls, [71], 'idempotent claim does not re-inject same URL');
  assert.deepEqual((await tabs.status()).observerSites, ['muse']);

  // Claim gating + kind whitelist at the SW.
  assert.equal(await tabs.onPageEvent(72, 'transcript'), false, 'non-claim tab dropped');
  assert.equal(await tabs.onPageEvent(71, 'bogus'), false);
  assert.equal(await tabs.onPageEvent(71, 'transcript'), true);
  assert.deepEqual(pageEvents(), [{ site: 'muse', kind: 'transcript' }]);

  // Document commit (even same URL: reload) forces re-injection; the
  // observer's duplicate navigated right after is deduped against the
  // tab navigated event the hub already turned into a page_event.
  await tabs.onDocumentCommitted(71, 'https://muse.ai/thread/a');
  assert.deepEqual(adapter.injectCalls, [71, 71]);
  assert.equal(await tabs.onPageEvent(71, 'navigated'), false, 'navigated deduped vs tab event');

  // SPA navigation: observer survives, no re-injection.
  await tabs.onTabNavigated(71, 'https://muse.ai/thread/a2');
  assert.deepEqual(adapter.injectCalls, [71, 71]);

  // Claim switch stops the old tab's observer; its late events drop.
  await tabs.claim({ site: 'muse', tabId: 72 });
  await observerIdle(tabs);
  assert.deepEqual(adapter.stopCalls, [71]);
  assert.deepEqual(adapter.injectCalls, [71, 71, 72]);
  assert.equal(await tabs.onPageEvent(71, 'transcript'), false);
  // Tab 72's earlier non-claim event reserved its rate-limit slot, so
  // this legitimate event merges into the trailing edge instead of
  // sending immediately — delivered at the window edge, not lost.
  assert.equal(await tabs.onPageEvent(72, 'activity'), false, 'coalesced by rate limit');
  await timers.advance(200);
  assert.deepEqual(pageEvents().at(-1), { site: 'muse', kind: 'activity' });

  // Release stops the observer too.
  await tabs.release({ site: 'muse' });
  await observerIdle(tabs);
  assert.deepEqual(adapter.stopCalls, [71, 72]);
  assert.deepEqual((await tabs.status()).observerSites, []);

  // Injection failure never fails the claim; the next re-claim retries.
  adapter.injectError = new Error('tab still loading');
  await tabs.claim({ site: 'hark', tabId: 73 });
  await observerIdle(tabs);
  assert.deepEqual((await tabs.status()).observerSites, []);
  adapter.injectError = null;
  await tabs.claim({ site: 'hark', tabId: 73 });
  await observerIdle(tabs);
  assert.deepEqual((await tabs.status()).observerSites, ['hark']);
  assert.equal(await tabs.onPageEvent(73, 'navigated'), true,
    'navigated with no recent tab event passes through');
  assert.deepEqual(pageEvents().at(-1), { site: 'hark', kind: 'navigated' });
});

await test('page events dropped while hub disconnected, never queued', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null } });
  const adapter = new FakeAdapter([{ id: 81, url: 'https://muse.ai/thread/a' }]);
  const { tabs, connection } = makeExtension({
    hub, adapter, timers,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected();
  await flush();
  await hub.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 81 });
  assert.equal(await tabs.onPageEvent(81, 'transcript'), true);
  await flush();
  assert.deepEqual(hub.eventsNamed('page').map((e) => e.params),
    [{ site: 'muse', kind: 'transcript' }]);

  hub.drop('vivaldi-dell');
  await flush();
  assert.equal(connection.state, 'waiting');
  assert.equal(await tabs.onPageEvent(81, 'activity'), false, 'offline: dropped');
  await timers.advance(1000); // backoff reconnect
  await flush();
  assert.equal(connection.state, 'connected');
  assert.equal(hub.eventsNamed('page').length, 1, 'offline event was not queued');
  assert.equal(await tabs.onPageEvent(81, 'activity'), true);
  await flush();
  assert.equal(hub.eventsNamed('page').length, 2);
  connection.stop();
});

await test('chrome adapter: observer injection order/worlds, stop message', async () => {
  const scriptCalls = [];
  const messageCalls = [];
  // Run the adapter's seed/verify funcs for real against a fake window
  // holding installed bridge/observer states of generation gen-1.
  globalThis.window = {
    __abPageBridge: { stopped: false, generation: 'gen-1' },
    __abPageObserver: { stopped: false, generation: 'gen-1' },
  };
  globalThis.chrome = {
    scripting: {
      executeScript: async (opts) => {
        scriptCalls.push(opts);
        return [{ result: opts.func ? opts.func(...opts.args) : null }];
      },
    },
    tabs: {
      sendMessage: async (tabId, msg) => { messageCalls.push([tabId, msg]); },
    },
  };
  try {
    const adapter = createChromeAdapter();
    await adapter.injectObserver(7, 'gen-1');
    assert.deepEqual(
      scriptCalls.map((c) => [c.target.tabId, c.world, c.files?.[0] || 'func', c.args || null]),
      [
        [7, 'ISOLATED', 'func', ['gen-1']], // seed generation
        [7, 'ISOLATED', 'src/page-bridge.js', null],
        [7, 'MAIN', 'func', ['gen-1']], // seed generation
        [7, 'MAIN', 'src/page-observer.js', null],
        [7, 'ISOLATED', 'func', ['__abPageBridge', 'gen-1']], // verify
        [7, 'MAIN', 'func', ['__abPageObserver', 'gen-1']], // verify
      ],
      'seed+bridge, seed+observer, then verify both worlds',
    );
    assert.equal(globalThis.window.__abPageGeneration, 'gen-1', 'seed func ran');

    // A world that did not actually install this generation (orphan
    // guard no-op, stopped state) rejects instead of false-reporting.
    globalThis.window.__abPageObserver = { stopped: false, generation: 'gen-0' };
    await assert.rejects(adapter.injectObserver(7, 'gen-1'), /did not install \(MAIN\)/);
    globalThis.window.__abPageBridge = { stopped: true, generation: 'gen-1' };
    await assert.rejects(adapter.injectObserver(7, 'gen-1'), /did not install \(ISOLATED\)/);

    await adapter.stopObserver(7, 'gen-1');
    assert.deepEqual(messageCalls, [[7, { type: 'ab-observer-stop', generation: 'gen-1' }]],
      'stop carries the SW generation for bridge validation');
  } finally {
    delete globalThis.chrome;
    delete globalThis.window;
  }
});

await test('observer/bridge generation: orphan replaced, baseline inherited, attributes', async () => {
  // Observer: a new generation replaces the old and inherits its
  // fingerprint baseline, so a delta accumulated across the swap fires
  // instead of being absorbed into a fresh baseline.
  const timers = new FakeTimers();
  const obs = makeObserverPage(timers);
  obs.install('gen-1');
  assert.equal(obs.observeOpts[0].attributes, true, 'attributes observed');
  assert.deepEqual([...obs.observeOpts[0].attributeFilter], ['aria-label', 'disabled']);
  obs.page.messages[0].text = 'hello, longer while orphaned';
  obs.install('gen-2');
  await timers.advance(200);
  assert.deepEqual(obs.kinds(), ['transcript'], 'delta across generation swap not lost');
  // Same generation repeat injection is still a no-op (one observer).
  obs.install('gen-2');
  obs.page.messages[0].text += ' more';
  obs.mutate();
  await timers.advance(200);
  assert.equal(obs.kinds().length, 2);
  // Send -> Stop is an aria-label attribute change only.
  obs.page.buttons = [{ label: 'Stop generating', disabled: false }];
  obs.mutate();
  await timers.advance(200);
  assert.equal(obs.kinds().at(-1), 'activity', 'Send->Stop relabel reported');
  // Ask button disabled -> enabled is a disabled attribute change only.
  obs.page.buttons = [{ label: 'Send', disabled: false }];
  obs.page.askButtons = [{ label: 'Allow', disabled: true }];
  obs.mutate();
  await timers.advance(200);
  obs.page.askButtons = [{ label: 'Allow', disabled: false }];
  obs.mutate();
  await timers.advance(200);
  assert.deepEqual(obs.kinds().slice(-2), ['activity', 'activity'], 'ask enable reported');

  // Pre-generation orphan observer shape ({stopped,timer,obs,cur}, no
  // stop()/generation): replaced, disconnected, baseline inherited.
  const timers2 = new FakeTimers();
  const obs2 = makeObserverPage(timers2);
  let disconnected = false;
  obs2.win.__abPageObserver = {
    stopped: false,
    timer: 0,
    obs: { disconnect() { disconnected = true; } },
    cur: { msg: '1|m1|5', act: 'false|false|false|false', path: '/thread/1' },
  };
  obs2.page.messages[0].text = 'changed under the orphan';
  obs2.install('gen-9');
  assert.equal(disconnected, true, 'orphan observer disconnected');
  assert.equal(obs2.win.__abPageObserver.generation, 'gen-9');
  await timers2.advance(200);
  assert.deepEqual(obs2.kinds(), ['transcript']);

  // Bridge: new generation replaces the old without stopping the MAIN
  // observer (no stop post), and only the new bridge forwards.
  const makeBridge = () => {
    const win = fakeWindow('https://hark.com', '/chat');
    const sent = [];
    let runtimeListener = null;
    let sendImpl = async (msg) => { sent.push(msg); };
    const sandbox = {
      window: win,
      location: win.location,
      chrome: {
        runtime: {
          sendMessage: (msg) => sendImpl(msg),
          onMessage: {
            addListener: (fn) => { runtimeListener = fn; },
            removeListener: (fn) => { if (runtimeListener === fn) runtimeListener = null; },
          },
        },
      },
    };
    return {
      win,
      sent,
      install: (generation) => {
        win.__abPageGeneration = generation;
        loadPageScript('page-bridge.js', sandbox);
      },
      post: (kind) => win.dispatch('message', {
        source: win, origin: 'https://hark.com', data: { __abPageEvent: 1, kind },
      }),
      setSend: (fn) => { sendImpl = fn; },
      runtime: (msg) => runtimeListener?.(msg),
    };
  };
  const bridge = makeBridge();
  bridge.install('gen-1');
  bridge.post('transcript');
  assert.equal(bridge.sent.length, 1);
  // Extension reload: old context dead; replacement happens before the
  // next event, so nothing is lost to the orphan.
  bridge.setSend(() => { throw new Error('Extension context invalidated'); });
  bridge.install('gen-2');
  assert.ok(bridge.win.posts.every(([d]) => d.__abLocateFlush === 1), 'replacement does not stop the observer (locate flush only)');
  bridge.setSend(async (msg) => { bridge.sent.push(msg); });
  bridge.post('activity');
  assert.equal(bridge.sent.length, 2, 'only the new bridge forwards, exactly once');
  assert.equal(bridge.sent[1].kind, 'activity');
  // A stale stop from the previous generation (or untagged) must not
  // kill the current bridge/observer.
  bridge.runtime({ type: 'ab-observer-stop', generation: 'gen-1' });
  bridge.runtime({ type: 'ab-observer-stop' });
  bridge.post('activity');
  assert.equal(bridge.sent.length, 3, 'stale-generation stop ignored');
  bridge.runtime({ type: 'ab-observer-stop', generation: 'gen-2' });
  assert.equal(bridge.win.posts.at(-1)[0].__abPageObserverStop, 1);
  assert.equal(bridge.win.posts.at(-1)[0].generation, 'gen-2',
    'forwarded stop carries the generation for observer validation');
  bridge.post('transcript');
  assert.equal(bridge.sent.length, 3, 'stopped new bridge stays silent');

  // Pre-generation orphan bridge shape ({stopped} only, listener reads
  // the shared state object): marking it stopped makes it inert.
  const orphan = makeBridge();
  const orphanState = { stopped: false };
  orphan.win.__abPageBridge = orphanState;
  orphan.win.addEventListener('message', (e) => {
    if (!orphanState.stopped && e.data?.__abPageEvent === 1) orphan.sent.push('orphan');
  });
  orphan.install('gen-9');
  assert.equal(orphanState.stopped, true, 'orphan bridge marked stopped');
  orphan.post('transcript');
  assert.equal(orphan.sent.length, 1);
  assert.equal(orphan.sent[0].kind, 'transcript', 'new bridge forwards, orphan does not');
});

await test('observer concurrency: force-fail retry, inject/stop serialised, flood merged', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 91, url: 'https://muse.ai/thread/a' },
    { id: 92, url: 'https://muse.ai/thread/b' },
  ]);
  const events = [];
  const tabs = new TabManager(adapter, {
    sendEvent: (event, params) => { events.push({ event, params }); return true; },
    timers,
    now: () => timers.now,
    observerGeneration: 'gen-test',
  });
  const pageEvents = () => events.filter((e) => e.event === 'page').map((e) => e.params);
  const url = 'https://muse.ai/thread/a';

  await tabs.claim({ site: 'muse', tabId: 91 });
  await observerIdle(tabs);
  assert.deepEqual(adapter.injectGenerations, ['gen-test'], 'generation seeded via adapter');
  assert.deepEqual((await tabs.status()).observerSites, ['muse']);

  // Forced re-injection failure deletes the record: status must not
  // false-report, and the idempotent re-claim must retry (not skip on
  // the stale same-URL record).
  adapter.injectError = new Error('document replaced mid-inject');
  await tabs.onDocumentCommitted(91, url);
  assert.deepEqual((await tabs.status()).observerSites, [], 'failed force-inject: no false positive');
  adapter.injectError = null;
  const injectsBeforeRetry = adapter.injectCalls.length;
  await tabs.claim({ site: 'muse', tabId: 91 });
  await observerIdle(tabs);
  assert.equal(adapter.injectCalls.length, injectsBeforeRetry + 1, 're-claim retries injection');
  assert.deepEqual((await tabs.status()).observerSites, ['muse']);

  // Inject in flight -> release: the stop queues behind the inject and
  // runs after it, so the completed inject cannot leak past the release.
  let releaseInject;
  adapter.injectGate = new Promise((r) => { releaseInject = r; });
  const commit = tabs.onDocumentCommitted(91, url);
  await flush();
  assert.deepEqual(adapter.observerOps.at(-1), ['inject', 91], 'force inject started');
  const release = tabs.release({ site: 'muse' });
  await flush();
  assert.ok(!adapter.stopCalls.includes(91), 'stop waits for the in-flight inject');
  adapter.injectGate = null;
  releaseInject();
  await commit;
  await release;
  await observerIdle(tabs);
  assert.deepEqual(adapter.observerOps.slice(-2), [['inject', 91], ['stop', 91]]);
  assert.deepEqual((await tabs.status()).observerSites, []);
  assert.equal(tabs.claimedTabId('muse'), null);

  // Stop in flight -> stale inject (commit handler that checked the
  // claim before the release): queues behind the stop, then refuses
  // because the claim is gone. No observer leaks into the non-claim tab.
  await tabs.claim({ site: 'muse', tabId: 91 });
  await observerIdle(tabs);
  let releaseStop;
  adapter.stopGate = new Promise((r) => { releaseStop = r; });
  const release2 = tabs.release({ site: 'muse' });
  await flush();
  assert.deepEqual(adapter.observerOps.at(-1), ['stop', 91], 'stop started');
  const injectsBeforeStale = adapter.injectCalls.length;
  const stale = tabs.ensureObserver(91, url, { force: true });
  await flush();
  assert.equal(adapter.injectCalls.length, injectsBeforeStale, 'inject waits for the in-flight stop');
  adapter.stopGate = null;
  releaseStop();
  await release2;
  await observerIdle(tabs);
  assert.equal(await stale, false, 'stale inject refuses after claim ended');
  assert.equal(adapter.injectCalls.length, injectsBeforeStale, 'no injection into non-claim tab');
  assert.deepEqual((await tabs.status()).observerSites, []);

  // Forged-event flood: 100 events in one tick -> one leading send,
  // one merged trailing send (highest-priority kind), nothing more.
  await tabs.claim({ site: 'muse', tabId: 91 });
  await observerIdle(tabs);
  await timers.advance(1000); // clear the navigated dedupe window
  const pageBeforeFlood = pageEvents().length;
  const kinds = ['navigated', 'transcript', 'activity'];
  const results = await Promise.all(Array.from(
    { length: 100 },
    (_, i) => tabs.onPageEvent(91, kinds[i % 3]),
  ));
  assert.equal(results.filter(Boolean).length, 1, 'only the leading event sends immediately');
  assert.equal(pageEvents().length, pageBeforeFlood + 1);
  await timers.advance(200);
  assert.equal(pageEvents().length, pageBeforeFlood + 2, 'flood merges into one trailing event');
  assert.deepEqual(pageEvents().at(-1), { site: 'muse', kind: 'navigated' },
    'highest-priority kind wins the merge');
  await timers.advance(1000);
  assert.equal(pageEvents().length, pageBeforeFlood + 2, 'no further sends');

  // A pending merged event is cancelled when the claim ends.
  assert.equal(await tabs.onPageEvent(91, 'transcript'), true);
  const pageBeforeRelease = pageEvents().length;
  for (let i = 0; i < 10; i += 1) await tabs.onPageEvent(91, 'activity');
  await tabs.release({ site: 'muse' });
  await timers.advance(1000);
  assert.equal(pageEvents().length, pageBeforeRelease, 'pending event cancelled on release');
});

await test('PR #7 review: detach race, attaching detach, reconcile, markers', async () => {
  const { timers, adapter, req, attachEvents, tabs, connection } = await makeStage3();

  // Self-initiated detach echo must not kill the next session: gate the
  // idle-detach IPC, fire onDetach during it, then snapshot (waits out
  // the detach, re-attaches cleanly, no canceled_by_user event).
  await req('snapshot', { site: 'muse' });
  let releaseDetach;
  adapter.dbgDetachGate = new Promise((r) => { releaseDetach = r; });
  const releasePending = timers.advance(5000); // idle detach fires, gated
  await flush();
  tabs.onDebuggerDetach(11, 'canceled_by_user'); // echo of our own detach
  const snapPending = req('snapshot', { site: 'muse' });
  await flush();
  assert.equal(adapter.dbg('attach').length, 1, 'new attach waits for in-flight detach');
  adapter.dbgDetachGate = null;
  releaseDetach();
  await releasePending;
  await snapPending;
  assert.equal(adapter.dbg('attach').length, 2);
  assert.ok(adapter.dbgAttached.has(11));
  assert.ok(!attachEvents().some((e) => e.reason === 'canceled_by_user'),
    'own detach echo swallowed, not misreported');
  assert.deepEqual((await req('status')).attachedSites, ['muse']);

  // Same-document navigation keeps refs; document navigation kills them.
  await tabs.onTabNavigated(11, 'https://muse.ai/thread/2', { sameDocument: true });
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {},
    'pushState navigation does not stale refs');

  // Detach during attach IPC: waits, then detaches — no leaked attach.
  await req('release', { site: 'muse' });
  await req('claim', { site: 'muse', tabId: 11 });
  let releaseAttach;
  adapter.dbgAttachGate = new Promise((r) => { releaseAttach = r; });
  const snap2 = req('snapshot', { site: 'muse' });
  await flush();
  const release2 = req('release', { site: 'muse' });
  await flush();
  adapter.dbgAttachGate = null;
  releaseAttach();
  await snap2.catch(() => {}); // snapshot may fail once session is gone
  await release2;
  await flush();
  assert.ok(!adapter.dbgAttached.has(11), 'attach completed then detached, not leaked');
  assert.deepEqual((await req('status')).attachedSites, []);

  // SW-restart reconciliation: leftover muse attach detached, other
  // sites' targets untouched, unattached targets ignored.
  adapter.dbgAttached.add(11);
  adapter.dbgExtraTargets = [
    { tabId: 99, attached: true, url: 'https://example.com/' },
    { tabId: 98, attached: false, url: 'https://hark.com/chat' },
  ];
  await tabs.reconcileDebugger();
  assert.ok(!adapter.dbgAttached.has(11), 'leftover muse attach detached');
  assert.ok(!adapter.dbg('detach').some((p) => p.tabId === 99 || p.tabId === 98),
    'non-site / unattached targets untouched');
  adapter.dbgExtraTargets = [];

  // AX markers: token strings and top-level fields.
  const marked = axOutline([
    {
      nodeId: '1', role: { value: 'button' }, name: { value: 'Menu' }, backendDOMNodeId: 5, childIds: [],
      properties: [
        { name: 'expanded', value: { value: 'expanded' } },
        { name: 'pressed', value: { value: 'mixed' } },
        { name: 'checked', value: { value: 'true' } },
      ],
      selected: true,
    },
  ], 200);
  assert.equal(marked.outline,
    '- button "Menu" [checked] [expanded] [selected] [pressed=mixed] [ref=e1]\n');

  // Unknown attach failure is internal, not debugger_busy.
  assert.equal(classifyAttachFailure(new Error('Cannot access a chrome:// URL')).code, 'internal');
  assert.equal(
    classifyAttachFailure(new Error('Another debugger is already attached')).code,
    'debugger_busy',
  );
  connection.stop();
});

await test('observer work never blocks claim/open/release (PR #8 review)', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 95, url: 'https://muse.ai/thread/a' },
  ]);
  const tabs = new TabManager(adapter, {
    sendEvent: () => true, timers, now: () => timers.now,
  });
  // Inject gated (document_idle on a loading page): claim still returns.
  let releaseInject;
  adapter.injectGate = new Promise((r) => { releaseInject = r; });
  await tabs.claim({ site: 'muse', tabId: 95 });
  assert.equal(tabs.claimedTabId('muse'), 95, 'claim returns while inject in flight');
  // open on the existing claim likewise; fresh open does not inject at
  // all (about:blank), onDocumentCommitted covers it.
  const opened = await tabs.open({ site: 'muse', url: 'https://muse.ai/thread/a' });
  assert.equal(opened.tabId, 95);
  adapter.injectGate = null;
  releaseInject();
  await observerIdle(tabs);
  const injectsBeforeFresh = adapter.injectCalls.length;
  const fresh = await tabs.open({ site: 'muse', url: 'https://muse.ai/thread/b', fresh: true });
  await observerIdle(tabs);
  assert.equal(adapter.injectCalls.length, injectsBeforeFresh,
    'fresh open does not inject into about:blank');
  await tabs.onDocumentCommitted(fresh.tabId, 'https://muse.ai/thread/b');
  assert.equal(adapter.injectCalls.length, injectsBeforeFresh + 1,
    'commit injects into the fresh tab');
  // Stop gated (sendMessage to a document being replaced): release
  // still returns, stop lands in the background.
  let releaseStop;
  adapter.stopGate = new Promise((r) => { releaseStop = r; });
  await tabs.release({ site: 'muse' });
  assert.equal(tabs.claimedTabId('muse'), null, 'release returns while stop in flight');
  adapter.stopGate = null;
  releaseStop();
  await observerIdle(tabs);
  assert.deepEqual((await tabs.status()).observerSites, []);
});

await test('default timers are this-safe (Vivaldi SW Illegal invocation)', async () => {
  // Browsers throw "Illegal invocation" when setTimeout is called with a
  // non-global this (the old { setTimeout } shorthand stored on the
  // instance); node does not, so assert the shipped defaults route
  // through globalThis instead of storing the bare natives.
  for (const file of ['connection.js', 'tabs.js', 'debugger.js']) {
    const code = readFileSync(new URL(`../src/${file}`, import.meta.url), 'utf8');
    assert.ok(!code.includes('|| { setTimeout, clearTimeout }'), `${file} stores bare timers`);
    assert.ok(code.includes('globalThis.setTimeout'), `${file} wraps timers`);
  }
  const conn = new HubConnection({ getConfig: async () => ({}), createSocket: () => { throw new Error('no'); }, handlers: {} });
  const id = conn.timers.setTimeout(() => {}, 1);
  conn.timers.clearTimeout(id);
});

// ---- audit regressions ----

await test('audit: persisted retry wait survives SW recycle, alarm cannot punch through', async () => {
  // Pair rejection ends the manual request; the persisted wait still keeps
  // alarms/cold starts from reconnecting, and no retry follows it.
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: {} });
  const config = { hubUrl: 'ws://x/api/ext', token: null, browserId: null, browserKind: 'edge', pairRequested: true };
  const retryStore = {};
  const now = () => 1_000_000 + timers.now;
  const first = makeExtension({
    hub, adapter: new FakeAdapter(), timers, config, retryStore, now,
  });
  await first.connection.ensureConnected();
  await flush();
  assert.equal(first.connection.state, 'pairing');
  hub.rejectPair();
  await flush();
  assert.equal(first.connection.state, 'waiting');
  assert.equal(retryStore.state.state, 'waiting');
  assert.equal(retryStore.state.retryNotBefore, 1_000_000 + 60_000,
    'retryNotBefore persisted');
  await first.connection.ensureConnected(); // alarm wakeup
  await timers.advance(30_000);
  await first.connection.ensureConnected(); // next alarm
  assert.equal(hub.connectCount, 1, 'alarm does not punch through the wait');
  first.connection.stop(); // simulate SW recycle: timers die, store lives
  const second = makeExtension({
    hub, adapter: new FakeAdapter(), timers, config, retryStore, now,
  });
  await second.connection.ensureConnected();
  assert.equal(second.connection.state, 'waiting', 'cold start restores the wait');
  assert.equal(hub.connectCount, 1);
  await timers.advance(31_000); // deadline reached
  await flush();
  assert.equal(hub.connectCount, 1, 'rejected manual pairing never retries on its own');
  assert.equal(second.connection.state, 'unpaired');
  second.connection.stop();

  // Superseded (4001): same persistence, state included.
  const timers2 = new FakeTimers();
  const token = 'a'.repeat(64);
  const hub2 = new MockHub({ tokens: { [token]: null } });
  const config2 = { hubUrl: 'ws://x/api/ext', token, browserId: 'vivaldi-dell' };
  const storeA = {};
  let now2 = 2_000_000;
  const a = makeExtension({
    hub: hub2, adapter: new FakeAdapter(), timers: timers2, config: config2,
    retryStore: storeA, now: () => now2,
  });
  await a.connection.ensureConnected();
  await flush();
  const b = makeExtension({
    hub: hub2, adapter: new FakeAdapter(), timers: timers2, config: config2,
    retryStore: {}, now: () => now2,
  });
  await b.connection.ensureConnected();
  await flush();
  assert.equal(a.connection.state, 'superseded');
  assert.equal(storeA.state.state, 'superseded');
  assert.equal(storeA.state.retryNotBefore, now2 + 5 * 60_000);
  a.connection.stop();
  const a2 = makeExtension({
    hub: hub2, adapter: new FakeAdapter(), timers: timers2, config: config2,
    retryStore: storeA, now: () => now2,
  });
  const count = hub2.connectCount;
  await a2.connection.ensureConnected();
  assert.equal(a2.connection.state, 'superseded', 'cold start restores superseded');
  assert.equal(hub2.connectCount, count, 'no fight-back after recycle');
  now2 += 5 * 60_000;
  await a2.connection.ensureConnected();
  await flush();
  assert.equal(a2.connection.state, 'connected');
  assert.equal(b.connection.state, 'superseded');
  a2.connection.stop();
  b.connection.stop();
});

// Minimal socket that never closes on its own: close() records but does
// not emit onclose (half-open), emitClose delivers it explicitly.
class AuditSocket {
  constructor(url) {
    this.url = url;
    this.sent = [];
    this.closeCalls = 0;
  }
  send(text) { this.sent.push(JSON.parse(text)); }
  close() { this.closeCalls += 1; }
  open() { this.onopen?.(); }
  message(frame) { this.onmessage?.({ data: JSON.stringify(frame) }); }
  emitClose(code = 1006) { this.onclose?.({ code, reason: '' }); }
  welcome(pingIntervalMs = 5_000) {
    this.message({
      id: 'x-0', ok: true,
      result: { protoVersion: PROTO_VERSION, pingIntervalMs, hubVersion: 'audit' },
    });
  }
}

function makeAuditConnection({ timers, sockets, handlers = {}, getConfig, retryStore = {} }) {
  return new HubConnection({
    loadRetryState: async () => retryStore.state || null,
    saveRetryState: async (state) => { retryStore.state = state; },
    getConfig: getConfig || (async () => ({
      hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64),
      browserId: 'vivaldi-dell', pairedHost: 'ws://x',
    })),
    createSocket: (url) => {
      const socket = new AuditSocket(url);
      sockets.push(socket);
      return socket;
    },
    handlers,
    timers,
    random: () => 0.5,
    now: () => timers.now,
  });
}

await test('audit: half-open connect/handshake/watchdog timeouts schedule reconnect, ping clamped', async () => {
  const timers = new FakeTimers();
  const sockets = [];
  const connection = makeAuditConnection({ timers, sockets });
  await connection.ensureConnected();
  assert.equal(connection.state, 'connecting');
  assert.equal(sockets.length, 1);
  // Socket never opens, never closes: deadline armed at createSocket.
  await timers.advance(4_999);
  assert.equal(connection.state, 'connecting');
  await timers.advance(1);
  assert.equal(connection.state, 'waiting', 'connect timeout schedules reconnect itself');
  assert.equal(sockets[0].closeCalls, 1);
  await timers.advance(1_000); // backoff attempt 0
  assert.equal(sockets.length, 2);
  // Opens but hello is never answered, close never arrives.
  sockets[1].open();
  assert.equal(connection.state, 'handshaking');
  assert.equal(sockets[1].sent[0].method, 'hello');
  await timers.advance(5_000);
  assert.equal(connection.state, 'waiting', 'handshake timeout does not depend on onclose');
  await timers.advance(2_000); // backoff attempt 1
  assert.equal(sockets.length, 3);
  sockets[2].open();
  sockets[2].welcome(3_600_000); // absurd ping interval
  assert.equal(connection.state, 'connected');
  assert.equal(connection.pingIntervalMs, 25_000, 'pingIntervalMs clamped to 25s compat ceiling');
  // Watchdog: 3x clamped ping without a ping, socket never closes.
  await timers.advance(74_999);
  assert.equal(connection.state, 'connected');
  await timers.advance(1);
  assert.equal(connection.state, 'waiting', 'watchdog schedules reconnect itself');
  assert.equal(sockets[2].closeCalls, 1);
  await timers.advance(1_000); // attempt reset after 60s stable (75s watchdog)
  assert.equal(sockets.length, 4, 'reconnected after watchdog');
  connection.stop();
});

await test('audit: restart races in-flight connect; connect exception backs off', async () => {
  // getConfig for the first connect is gated; restart meanwhile must
  // start its own connect with the new config, and the stale connect
  // must abort instead of creating a socket over it.
  const timers = new FakeTimers();
  const sockets = [];
  let configCalls = 0;
  let releaseConfig;
  const configGate = new Promise((r) => { releaseConfig = r; });
  const connection = makeAuditConnection({
    timers,
    sockets,
    getConfig: async () => {
      configCalls += 1;
      if (configCalls === 1) {
        await configGate;
        return {
          hubUrl: 'ws://old/api/ext', token: 'a'.repeat(64),
          browserId: 'vivaldi-dell', pairedHost: 'ws://old',
        };
      }
      return {
        hubUrl: 'ws://new/api/ext', token: 'a'.repeat(64),
        browserId: 'vivaldi-dell', pairedHost: 'ws://new',
      };
    },
  });
  const firstEnsure = connection.ensureConnected();
  await flush();
  assert.equal(sockets.length, 0, 'first connect still in getConfig');
  await connection.restart();
  assert.deepEqual(sockets.map((s) => s.url), ['ws://new/api/ext'],
    'restart connects with the new config without awaiting the stale connect');
  releaseConfig();
  await firstEnsure;
  await flush();
  assert.deepEqual(sockets.map((s) => s.url), ['ws://new/api/ext'],
    'stale connect aborted, no old-config socket');
  assert.equal(connection.state, 'connecting');
  connection.stop();

  // getConfig throwing schedules a backoff reconnect, not a wedge.
  const timers2 = new FakeTimers();
  const sockets2 = [];
  let calls2 = 0;
  const connection2 = makeAuditConnection({
    timers: timers2,
    sockets: sockets2,
    getConfig: async () => {
      calls2 += 1;
      if (calls2 === 1) throw new Error('storage unavailable');
      return {
        hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64),
        browserId: 'vivaldi-dell', pairedHost: 'ws://x',
      };
    },
  });
  await connection2.ensureConnected();
  assert.equal(connection2.state, 'waiting', 'connect exception -> waiting, not stuck');
  assert.equal(sockets2.length, 0);
  await timers2.advance(1_000);
  assert.equal(sockets2.length, 1, 'retried after backoff');
  connection2.stop();

  // Explicit restart clears a persisted wait even before it was loaded
  // in this lifetime, so it cannot resurrect on the next recycle.
  const timers3 = new FakeTimers();
  const sockets3 = [];
  const retryStore3 = {
    state: { retryNotBefore: 300_000, state: 'superseded', detail: 'x' },
  };
  const connection3 = makeAuditConnection({ timers: timers3, sockets: sockets3, retryStore: retryStore3 });
  await connection3.restart();
  assert.equal(sockets3.length, 1, 'restart connects immediately despite persisted wait');
  assert.equal(retryStore3.state, null, 'persisted wait cleared by restart');
  connection3.stop();
});

await test('audit: dispatch late response pinned to old socket, timeout abandons', async () => {
  const timers = new FakeTimers();
  const sockets = [];
  let releaseEval;
  let releaseStatus;
  const contexts = {};
  const connection = makeAuditConnection({
    timers,
    sockets,
    handlers: {
      eval: (params, ctx) => {
        contexts.eval = ctx;
        return new Promise((r) => { releaseEval = () => r({ value: 1 }); });
      },
      status: (params, ctx) => {
        contexts.status = ctx;
        return new Promise((r) => { releaseStatus = () => r({ ok: true }); });
      },
    },
  });
  await connection.ensureConnected();
  sockets[0].open();
  sockets[0].welcome();
  assert.equal(connection.state, 'connected');
  sockets[0].message({ id: 'h-1', method: 'eval', params: { site: 'muse', expression: '1' } });
  await flush();
  assert.ok(contexts.eval, 'handler running');
  // Connection drops and is replaced while the handler is in flight.
  sockets[0].emitClose(1006);
  assert.equal(connection.state, 'waiting');
  await timers.advance(1_000);
  assert.equal(sockets.length, 2);
  sockets[1].open();
  sockets[1].welcome();
  assert.equal(connection.state, 'connected');
  releaseEval();
  await flush();
  assert.ok(!sockets[1].sent.some((f) => f.id === 'h-1'),
    'late response not sent on the new socket');
  assert.ok(!sockets[0].sent.some((f) => f.id === 'h-1'),
    'late response not sent on the dead socket either');

  // Timeout: abandon flag + AbortSignal fire, exactly one response.
  sockets[1].message({ id: 'h-2', method: 'status', params: {} });
  await flush();
  await timers.advance(5_000); // status cap
  const timeoutFrames = sockets[1].sent.filter((f) => f.id === 'h-2');
  assert.equal(timeoutFrames.length, 1);
  assert.equal(timeoutFrames[0].error.code, 'timeout');
  assert.equal(contexts.status.abandoned, true, 'abandon flag set on timeout');
  assert.equal(contexts.status.signal.aborted, true, 'AbortSignal fired on timeout');
  releaseStatus();
  await flush();
  assert.equal(sockets[1].sent.filter((f) => f.id === 'h-2').length, 1,
    'abandoned handler sends no second response');
  connection.stop();
});

await test('audit debugger: attach URL recheck, attaching completion, reconcile exclusion', async () => {
  // Tab navigates off-site during the attach IPC: completion validation
  // self-detaches and fails instead of attaching to a non-site page.
  {
    const { adapter, req, attachEvents, connection } = await makeStage3();
    let releaseAttach;
    adapter.dbgAttachGate = new Promise((r) => { releaseAttach = r; });
    const pending = req('snapshot', { site: 'muse' });
    const rejected = assert.rejects(pending, (e) => e.code === 'tab_gone');
    await flush();
    adapter.tabs.get(11).url = 'https://example.com/';
    adapter.dbgAttachGate = null;
    releaseAttach();
    await rejected;
    assert.ok(!adapter.dbgAttached.has(11), 'off-site attach self-detached');
    assert.deepEqual(attachEvents(), [], 'no attached:true for the invalid attach');
    adapter.tabs.get(11).url = 'https://muse.ai/thread/1';
    await req('snapshot', { site: 'muse' });
    assert.ok(adapter.dbgAttached.has(11), 'clean re-attach afterwards');
    connection.stop();
  }

  // Claim switch during attach: the attaching session is no longer
  // current at completion, so it self-detaches, emits nothing, and the
  // snapshot fails instead of running on a detached session.
  {
    const { adapter, req, attachEvents, tabs, connection } = await makeStage3();
    adapter.tabs.set(12, {
      id: 12, url: 'https://muse.ai/thread/2', title: '', active: false,
      lastAccessed: 0, windowId: 1,
    });
    let releaseAttach;
    adapter.dbgAttachGate = new Promise((r) => { releaseAttach = r; });
    const pending = req('snapshot', { site: 'muse' });
    const rejected = assert.rejects(pending, (e) => e.code === 'tab_gone');
    await flush();
    const claimSwitch = tabs.claim({ site: 'muse', tabId: 12 });
    await flush();
    adapter.dbgAttachGate = null;
    releaseAttach();
    await rejected;
    await claimSwitch;
    assert.ok(!adapter.dbgAttached.has(11), 'superseded attach self-detached');
    assert.equal(tabs.claimedTabId('muse'), 12);
    assert.deepEqual(attachEvents(), [], 'no attach events for the superseded session');
    await req('snapshot', { site: 'muse' });
    assert.ok(adapter.dbgAttached.has(12));
    assert.deepEqual(attachEvents(), [{ site: 'muse', attached: true }]);
    connection.stop();
  }

  // Reconcile mutual exclusion: concurrent reconciles share one run,
  // and a snapshot arriving mid-reconcile waits instead of attaching
  // into the reconcile detach.
  {
    const { adapter, req, tabs, connection } = await makeStage3();
    adapter.dbgAttached.add(11); // leftover attach from a previous SW
    let releaseDetach;
    adapter.dbgDetachGate = new Promise((r) => { releaseDetach = r; });
    const reconcile1 = tabs.reconcileDebugger();
    const reconcile2 = tabs.reconcileDebugger();
    await flush();
    assert.equal(adapter.dbg('detach').length, 1, 'concurrent reconciles detach once');
    const pending = req('snapshot', { site: 'muse' });
    await flush();
    assert.equal(adapter.dbg('attach').length, 0, 'snapshot waits for reconcile');
    adapter.dbgDetachGate = null;
    releaseDetach();
    await Promise.all([reconcile1, reconcile2]);
    await pending;
    assert.equal(adapter.dbg('attach').length, 1, 'snapshot attaches after reconcile');
    assert.ok(adapter.dbgAttached.has(11));
    connection.stop();
  }
});

await test('missing self-detach echo cannot consume a real cancellation on a successor', async () => {
  const { adapter, req, tabs, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });
  await req('release', { site: 'muse' }); // Chrome emits no echo
  await req('claim', { site: 'muse', tabId: 11 });
  await req('snapshot', { site: 'muse' });
  adapter.dbgAttached.delete(11); // the user actually detached the successor
  const check = tabs.onDebuggerDetach(11, 'canceled_by_user');
  assert.throws(() => tabs.debugger.assertNotPaused(11), (e) => e.code === DEBUGGER_PAUSED_CODE);
  await check;
  await tabs.debuggerPausePersist;
  assert.equal(tabs.isDebuggerPaused(11), true);
  await assert.rejects(req('snapshot', { site: 'muse' }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  assert.equal(adapter.dbg('attach').length, 2);
  connection.stop();
});

await test('debugger pause survives a transient write failure; failed resume never grants permission', async () => {
  const { adapter, req, tabs, timers, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });
  const save = adapter.sessionSet.bind(adapter);
  let failures = 1;
  adapter.sessionSet = async (key, value) => {
    if (key === 'abDebuggerPaused' && failures-- > 0) throw new Error('storage unavailable');
    return save(key, value);
  };
  tabs.onDebuggerDetach(11, 'canceled_by_user');
  await tabs.debuggerPausePersist;
  assert.deepEqual(await new TabManager(adapter).debuggerPausedTabs(), [{ tabId: 11, site: 'muse' }]);
  failures = 2;
  await assert.rejects(tabs.resumeDebuggerTab(11), /未能保存/);
  await assert.rejects(req('snapshot', { site: 'muse' }), (e) => e.code === DEBUGGER_PAUSED_CODE);
  await timers.advance(5000);
  await tabs.debuggerPausePersist;
  assert.equal(tabs.isDebuggerPaused(11), true);
  assert.deepEqual(adapter.session.abDebuggerPaused, { 11: 'muse' });
  assert.equal((await tabs.resumeDebuggerTab(11)).resumed, true);
  assert.deepEqual(adapter.session.abDebuggerPaused, {});
  connection.stop();
});

await test('audit debugger: detach echo count, inFlight bound to session instance', async () => {
  // Delayed self-detach echo arriving after a re-attach is consumed by
  // count; the next onDetach is genuine and kills the session.
  {
    const { adapter, req, attachEvents, tabs, connection } = await makeStage3();
    await req('snapshot', { site: 'muse' });
    await req('release', { site: 'muse' }); // self-detach; echo not yet delivered
    await req('claim', { site: 'muse', tabId: 11 });
    await req('snapshot', { site: 'muse' });
    assert.ok(adapter.dbgAttached.has(11));
    tabs.onDebuggerDetach(11, 'canceled_by_user'); // delayed echo of our detach
    await flush();
    assert.ok(adapter.dbgAttached.has(11), 'expected echo does not kill the new session');
    assert.deepEqual((await req('status')).attachedSites, ['muse']);
    tabs.onDebuggerDetach(11, 'canceled_by_user'); // genuine external detach
    await flush();
    assert.deepEqual((await req('status')).attachedSites, [],
      'genuine detach beyond the expected count registers');
    assert.deepEqual(attachEvents().at(-1),
      { site: 'muse', attached: false, reason: 'canceled_by_user' });
    connection.stop();
  }

  // A request handle bound to session 1 ending after session 2 replaced
  // it must not decrement/arm session 2 while its own request runs.
  {
    const { timers, adapter, req, tabs, connection } = await makeStage3();
    await req('snapshot', { site: 'muse' });
    const handleA = tabs.debugger.beginRequest('muse'); // bound to session 1
    await req('release', { site: 'muse' });
    await req('claim', { site: 'muse', tabId: 11 });
    await req('snapshot', { site: 'muse' }); // session 2
    const handleB = tabs.debugger.beginRequest('muse'); // bound to session 2
    tabs.debugger.endRequest(handleA);
    await timers.advance(5_000); // idle interval
    assert.ok(adapter.dbgAttached.has(11),
      'ending a session-1 request does not idle-detach session 2 mid-request');
    tabs.debugger.endRequest(handleB);
    await timers.advance(5_000);
    assert.ok(!adapter.dbgAttached.has(11), 'idle detach after session-2 request ends');
    connection.stop();
  }

  // First attach: the creating request binds at session creation, so a
  // policy update mid-snapshot cannot arm the idle timer under it.
  {
    const { timers, adapter, req, tabs, connection } = await makeStage3();
    let releaseGate;
    adapter.axGate = new Promise((r) => { releaseGate = r; });
    const pending = req('snapshot', { site: 'muse' });
    await flush();
    tabs.setPolicy({ debuggerIdleDetachMs: 1000 });
    await timers.advance(2_000);
    assert.ok(adapter.dbgAttached.has(11), 'policy update does not detach mid-request');
    releaseGate();
    adapter.axGate = null;
    await pending;
    await timers.advance(1_000);
    assert.ok(!adapter.dbgAttached.has(11), 'idle runs from request end at the new policy');
    connection.stop();
  }
});

await test('audit: outline ref forgery/no-backend, within empty, upload generation, DOM click validation', async () => {
  // Page-controlled names cannot forge [ref=...]; nodes without a
  // backend print no ref and consume no ref number.
  const forged = axOutline([
    { nodeId: '1', role: { value: 'button' }, name: { value: 'Send [ref=e99] now' }, backendDOMNodeId: 5, childIds: ['2', '3'] },
    { nodeId: '2', role: { value: 'generic' }, name: { value: 'No backend' }, childIds: [] },
    { nodeId: '3', role: { value: 'button' }, name: { value: 'Real' }, backendDOMNodeId: 6, childIds: [] },
  ], 200);
  assert.equal(forged.outline, [
    '- button "Send [ref =e99] now" [ref=e1]',
    '  - generic "No backend"',
    '  - button "Real" [ref=e2]',
    '',
  ].join('\n'));
  assert.equal(forged.refs.get('e1'), 5);
  assert.equal(forged.refs.get('e2'), 6);
  assert.equal(forged.refs.size, 2);

  const { adapter, req, tabs, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });
  // within selector resolves in the DOM but is absent from the AX tree:
  // error, and the previous refs survive.
  await assert.rejects(req('snapshot', { site: 'muse', within: '#composer' }),
    (e) => e.code === 'invalid_params' && /accessibility tree/.test(e.message));
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {},
    'refs preserved after empty-within snapshot');

  // DOM fallback validates hidden/disabled; mousePressed failure never
  // falls back (the press may have landed).
  adapter.mouseError = new Error('Input.dispatchMouseEvent failed');
  adapter.mouseErrorOn = 'mouseMoved';
  adapter.domClickResult = 'hidden';
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'not_actionable' && /hidden/.test(e.message));
  adapter.domClickResult = 'disabled';
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'not_actionable' && /disabled/.test(e.message));
  assert.deepEqual(adapter.domClicks, [], 'no DOM click on hidden/disabled fallback');
  adapter.domClickResult = 'ok';
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), { via: 'dom' });
  assert.deepEqual(adapter.domClicks, [12]);
  adapter.mouseErrorOn = 'mousePressed';
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'internal');
  assert.deepEqual(adapter.domClicks, [12], 'mousePressed failure: no DOM fallback');
  adapter.mouseError = null;
  adapter.mouseErrorOn = null;

  // Upload ids carry a per-SW generation; a new begin clears older
  // assemblies in the page and in our records.
  const input = { files: null, events: [], dispatchEvent(e) { this.events.push(e.type); return true; } };
  globalThis.window = globalThis;
  globalThis.document = { querySelector: (sel) => (sel === 'input[type=file]' ? input : null) };
  globalThis.DataTransfer = class { constructor() { this.items = { add: (f) => this._f.push(f) }; this._f = []; } get files() { return this._f; } };
  adapter.evalImpl = async (tabId, expression) => eval(expression);
  try {
    const first = await req('upload_begin', { site: 'muse', files: [{ name: 'a.txt', size: 1 }] });
    assert.match(first.uploadId, /^u-[A-Za-z0-9]{8,}-1$/, 'uploadId carries a generation');
    const otherManager = new TabManager(adapter, { sendEvent: () => true });
    assert.notEqual(otherManager.debugger.uploadGeneration, tabs.debugger.uploadGeneration,
      'a recycled SW gets a fresh upload generation');
    const second = await req('upload_begin', { site: 'muse', files: [{ name: 'b.txt', size: 1 }] });
    assert.deepEqual(Object.keys(globalThis.__abUpload), [second.uploadId],
      'begin clears older page assemblies');
    await assert.rejects(
      req('upload_chunk', {
        site: 'muse', uploadId: first.uploadId, fileIndex: 0, offset: 0,
        data: Buffer.from('x').toString('base64'),
      }),
      (e) => e.code === 'invalid_params',
      'superseded uploadId no longer addressable',
    );
    await req('upload_abort', { site: 'muse', uploadId: second.uploadId });
  } finally {
    delete globalThis.window; delete globalThis.document; delete globalThis.DataTransfer;
    delete globalThis.__abUpload;
  }
  connection.stop();
});

await test('audit tabs: serialize DAG, recentNav dedupe keeps invalidate + cleanup, observer stop generation', async () => {
  // Shared sub-objects (DAG) are cloneable; only true cycles fail.
  const shared = { x: 1 };
  assert.deepEqual(
    serializeEvalResult({ a: shared, b: [shared, { c: shared }] }),
    { a: { x: 1 }, b: [{ x: 1 }, { c: { x: 1 } }] },
  );
  const cyclic = { list: [] };
  cyclic.list.push(cyclic);
  assert.throws(() => serializeEvalResult(cyclic), /circular/);

  const { timers, adapter, req, tabs, connection } = await makeStage3();
  await req('snapshot', { site: 'muse' });
  // pushState report first (refs kept), document navigation to the same
  // URL deduped against it must still invalidate refs.
  await tabs.onTabNavigated(11, 'https://muse.ai/thread/2', { sameDocument: true });
  assert.deepEqual(await req('click', { site: 'muse', ref: 'e3' }), {},
    'same-document navigation keeps refs');
  await tabs.onTabNavigated(11, 'https://muse.ai/thread/2');
  await assert.rejects(req('click', { site: 'muse', ref: 'e3' }),
    (e) => e.code === 'stale_ref',
    'deduped document navigation still invalidates refs');
  // Expired dedupe entries are pruned, and tab removal drops its entry.
  assert.ok(tabs.recentNav.has(11));
  await timers.advance(1_001);
  await tabs.onTabNavigated(11, 'https://muse.ai/thread/3');
  assert.equal(tabs.recentNav.size, 1, 'expired entries pruned');
  assert.equal(tabs.recentNav.get(11).url, 'https://muse.ai/thread/3');
  await tabs.onTabRemoved(11);
  assert.ok(!tabs.recentNav.has(11), 'recentNav entry dropped on tab removal');
  connection.stop();

  // Observer stop carries this SW generation end to end.
  const timers2 = new FakeTimers();
  const adapter2 = new FakeAdapter([{ id: 91, url: 'https://muse.ai/thread/a' }]);
  const tabs2 = new TabManager(adapter2, {
    sendEvent: () => true, timers: timers2, now: () => timers2.now,
    observerGeneration: 'gen-audit',
  });
  await tabs2.claim({ site: 'muse', tabId: 91 });
  await observerIdle(tabs2);
  await tabs2.release({ site: 'muse' });
  await observerIdle(tabs2);
  assert.deepEqual(adapter2.stopGenerations, ['gen-audit']);

  // MAIN observer ignores a stop tagged with another generation.
  const timers3 = new FakeTimers();
  const obs = makeObserverPage(timers3);
  obs.install('gen-a');
  obs.win.dispatch('message', {
    source: obs.win, origin: 'https://muse.ai',
    data: { __abPageObserverStop: 1, generation: 'gen-b' },
  });
  obs.page.messages[0].text = 'still alive';
  obs.mutate();
  await timers3.advance(200);
  assert.deepEqual(obs.kinds(), ['transcript'], 'stale-generation stop ignored by observer');
  obs.win.dispatch('message', {
    source: obs.win, origin: 'https://muse.ai',
    data: { __abPageObserverStop: 1, generation: 'gen-a' },
  });
  obs.page.messages[0].text = 'after stop';
  obs.mutate();
  await timers3.advance(200);
  assert.deepEqual(obs.kinds(), ['transcript'], 'matching-generation stop stops the observer');
});

// ---- diagnostic log panel (src/logbook.js) ----

await test('logbook: redaction, ring cap, merge counting, restore, format', async () => {
  const hex = '0123456789abcdef'.repeat(4);
  assert.equal(redactSecrets(`Authorization: Bearer ${hex}`), 'Authorization: Bearer ***');
  assert.ok(!redactSecrets(`token=${hex}`).includes(hex));
  assert.ok(!redactSecrets(`{"token":"${hex}","browserId":"vivaldi-dell"}`).includes(hex));
  assert.ok(!redactSecrets(`hello 失败 ${hex}`).includes(hex));
  assert.ok(!redactSecrets('requestId 123e4567-e89b-12d3-a456-426614174000').includes('426614174000'));
  assert.ok(!redactSecrets(`secret: ${'Ab1_'.repeat(12)}`).includes('Ab1_Ab1_'));
  // Ordinary diagnostics survive untouched.
  assert.equal(
    redactSecrets('状态 connected：hub 0.3.75 ws://127.0.0.1:3220/api/ext 节点 vivaldi-dell'),
    '状态 connected：hub 0.3.75 ws://127.0.0.1:3220/api/ext 节点 vivaldi-dell',
  );

  let t = 1_000_000;
  const book = new LogBook({ now: () => t });
  book.add('error', 'dispatch', 'eval 失败 [internal] boom');
  t += 1_000;
  book.add('info', 'connection', '状态 waiting：与 hub 的连接已断开');
  t += 1_000;
  book.add('error', 'dispatch', 'eval 失败 [internal] boom'); // interleaved repeat merges
  t += 1_000;
  const merged = book.add('error', 'dispatch', 'eval 失败 [internal] boom');
  assert.equal(book.list().length, 2);
  assert.equal(merged.count, 3);
  assert.equal(merged.ts, 1_000_000);
  assert.equal(merged.lastTs, t);
  // After a quiet minute the same error is a fresh entry, not a merge.
  t += 61_000;
  book.add('error', 'dispatch', 'eval 失败 [internal] boom');
  assert.equal(book.list().filter((e) => e.category === 'dispatch').length, 2);

  // Ring cap: oldest evicted, newest kept.
  const ring = new LogBook({ capacity: 200, now: () => t });
  for (let i = 0; i < 250; i += 1) ring.add('info', 'sw', `entry ${i}`);
  assert.equal(ring.list().length, 200);
  assert.equal(ring.list()[0].message, 'entry 50');
  assert.equal(ring.list().at(-1).message, 'entry 249');

  // Phase 6: send-class probe lines survive ring eviction under flood.
  const pri = new LogBook({ capacity: 10, now: () => t });
  pri.add('info', 'api', '[locate] [store] sendRequest#1 name=chat.stream paramsKeys=[text]');
  for (let i = 0; i < 30; i += 1) pri.add('info', 'api', `ws msg noise bytes(${i})`);
  assert.equal(pri.list().length, 10);
  assert.ok(pri.list().some((e) => e.message.includes('name=chat.stream')),
    'priority send line not evicted by flood');

  // Restore merges persisted entries under fresh ones, re-redacts, and
  // drops malformed rows.
  const restored = new LogBook({ now: () => t });
  restored.add('info', 'sw', 'service worker 启动');
  restored.restore([
    { ts: t - 5_000, lastTs: t - 5_000, level: 'warn', category: 'pair', message: `旧令牌 ${hex}`, count: 2 },
    { ts: 'junk', message: 'bad' },
    null,
    { ts: t - 4_000, level: 'bogus', category: 'connection', message: '状态 connected' },
  ]);
  const entries = restored.list();
  assert.equal(entries.length, 3);
  assert.ok(!entries[0].message.includes(hex), 'restored entry re-redacted');
  assert.equal(entries[0].count, 2);
  assert.equal(entries[1].level, 'info'); // unknown level coerced
  assert.equal(entries.at(-1).message, 'service worker 启动');
  assert.match(LogBook.format(entries), /×2/);
  restored.clear();
  assert.deepEqual(restored.list(), []);
});

await test('log panel collection: connection state, dispatch errors, attach/detach', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({
    tokens: { ['a'.repeat(64)]: null },
    pingIntervalMs: 3_600_000,
    policy: { debuggerIdleDetachMs: 5000, heartbeatMs: 60000 },
  });
  const adapter = new FakeAdapter([{ id: 11, url: 'https://muse.ai/thread/1', title: 'Muse' }]);
  const logEvents = [];
  const { connection } = makeExtension({
    hub, adapter, timers, logEvents,
    config: { hubUrl: 'ws://127.0.0.1:3220/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' },
  });
  await connection.ensureConnected();
  await flush();
  assert.equal(connection.state, 'connected');
  const states = logEvents.filter((e) => e.category === 'connection').map((e) => e.message);
  assert.ok(states.some((m) => m.includes('connecting')), states.join(' | '));
  assert.ok(states.some((m) => m.includes('connected')), states.join(' | '));
  // Re-asserting the same state does not log again.
  const before = logEvents.length;
  connection.setState('connected', connection.detail);
  assert.equal(logEvents.length, before);

  // Unknown method + handler refusal both land as dispatch entries.
  await assert.rejects(hub.request('vivaldi-dell', 'no_such_method', {}),
    (e) => e.code === 'unknown_method');
  await assert.rejects(hub.request('vivaldi-dell', 'eval', { site: 'hark', expression: '1' }));
  const dispatch = logEvents.filter((e) => e.category === 'dispatch');
  assert.ok(dispatch.some((e) => e.message.includes('未知方法 no_such_method')), JSON.stringify(dispatch));
  assert.ok(dispatch.some((e) => e.message.startsWith('op=eval ') && e.message.includes('result=error')), JSON.stringify(dispatch));

  // Attach on first debugger use, detach on release.
  await hub.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 11 });
  await hub.request('vivaldi-dell', 'snapshot', { site: 'muse' });
  await hub.request('vivaldi-dell', 'release', { site: 'muse' });
  await flush();
  const dbg = logEvents.filter((e) => e.category === 'debugger').map((e) => e.message);
  assert.ok(dbg.some((m) => m.includes('attach muse tab 11')), dbg.join(' | '));
  assert.ok(dbg.some((m) => m.includes('detach muse tab 11')), dbg.join(' | '));
  connection.stop();

  // Pairing timeline: pending -> approved, with no token in any entry.
  const timers2 = new FakeTimers();
  const hub2 = new MockHub({ tokens: {} });
  const pairEvents = [];
  const ext2 = makeExtension({
    hub: hub2, adapter: new FakeAdapter(), timers: timers2, logEvents: pairEvents,
    config: { hubUrl: 'ws://127.0.0.1:3220/api/ext', token: null, browserId: null, browserKind: 'edge', pairRequested: true },
  });
  await ext2.connection.ensureConnected();
  await flush();
  const { token } = hub2.approvePair('edge-dell');
  await flush();
  const pair = pairEvents.filter((e) => e.category === 'pair').map((e) => e.message);
  assert.ok(pair.some((m) => m.includes('等待 hub 控制台确认')), pair.join(' | '));
  assert.ok(pair.some((m) => m.includes('配对成功：节点 edge-dell')), pair.join(' | '));
  assert.ok(!JSON.stringify(pairEvents).includes(token), 'token never reaches the log');
  ext2.connection.stop();
});

await test('welcome.browserId syncs renamed node into storage', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['b'.repeat(64)]: 'old-node' } });
  hub.welcomeBrowserId = 'new-node';
  const config = { hubUrl: 'ws://127.0.0.1:3220/api/ext', token: 'b'.repeat(64), browserId: 'old-node', browserKind: 'vivaldi' };
  const { connection } = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await connection.ensureConnected();
  await flush();
  assert.equal(config.browserId, 'new-node');
  connection.stop();
});

await test('hub deadlineMs caps dispatch; eval interrupted by navigation; site queue', async () => {
  // Dispatch timeout follows the hub budget (+2 s slack), not the 120 s cap.
  // Long advance must not trip the 15s ping watchdog (real hub pings
  // every 5s; mock hub does not auto-ping).
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null }, pingIntervalMs: 60_000 });
  const connection = new HubConnection({
    getConfig: async () => ({ hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell', pairedHost: 'ws://x' }),
    createSocket: hub.createSocket,
    handlers: { eval: () => new Promise(() => {}) },
    timers, random: () => 0.5,
  });
  await connection.ensureConnected(); await flush();
  const timedOut = assert.rejects(
    hub.request('vivaldi-dell', 'eval', { site: 'muse', expression: '1' }, 30000),
    (e) => e.code === 'timeout' && /timed out after 32000 ms/.test(e.message));
  await flush();
  await timers.advance(32_000);
  await timedOut;
  connection.stop();

  // Eval hanging across a navigation rejects after the grace, and the
  // per-site queue then lets the next eval run (no pile-up).
  const adapter = new FakeAdapter([{ id: 11, url: 'https://muse.ai/thread/a', active: true }]);
  const timers2 = new FakeTimers();
  const hub2 = new MockHub({ tokens: { ['b'.repeat(64)]: null } });
  const ext = makeExtension({ hub: hub2, adapter, timers: timers2,
    config: { hubUrl: 'ws://x/api/ext', token: 'b'.repeat(64), browserId: 'vivaldi-dell' } });
  await ext.connection.ensureConnected(); await flush();
  await hub2.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 11 });
  adapter.evalImpl = async (tabId, expression) => {
    if (expression === 'hang') return new Promise(() => {});
    return 'ok:' + expression;
  };
  const hung = assert.rejects(
    hub2.request('vivaldi-dell', 'eval', { site: 'muse', expression: 'hang' }, 30000),
    (e) => /interrupted by navigation/.test(e.message));
  const queued = hub2.request('vivaldi-dell', 'eval', { site: 'muse', expression: 'next' }, 30000);
  await flush();
  adapter.fireNavigate(11, 'https://muse.ai/thread/b');
  // grace timer is a real setTimeout in tabs.js; wait it out
  await new Promise((r) => setTimeout(r, 650));
  await hung;
  assert.deepEqual(await queued, { value: 'ok:next' });
  ext.connection.stop();
});


await test('disconnect: paused/stop never reconnect; unpause with pairing reconnects', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null } });
  const config = { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell', paused: true };
  const ext = makeExtension({ hub, adapter: new FakeAdapter(), timers, config });
  await ext.connection.ensureConnected();
  await flush();
  assert.equal(hub.connectCount, 0, 'paused (断开配对) never connects');
  config.paused = false;
  await ext.connection.restart();
  await flush();
  assert.equal(ext.connection.state, 'connected', 'paired extension reconnects after unpause');
  ext.connection.stop();
  const before = hub.connectCount;
  await timers.advance(5 * 60_000);
  await flush();
  assert.equal(hub.connectCount, before, 'stopped connection stays down');
});


await test('stress: frequent/concurrent navigate, drop mid-switch, home full-nav fallback, structured logs', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null } });
  const adapter = new FakeAdapter([{ id: 71, url: 'https://muse.ai/', active: true }]);
  adapter.timers = timers;
  // SPA anchor exists for thread/bbb only; others fall back to full nav
  // (home page / sidebar collapsed: no row anchor in DOM).
  adapter.evalImpl = async (tabId, expression) => {
    if (expression.includes("querySelectorAll('a[href]')")) {
      if (expression.includes('/thread/bbb')) {
        adapter.tabs.get(tabId).url = 'https://muse.ai/thread/bbb';
        return 'https://muse.ai/thread/bbb';
      }
      return null;
    }
    return { tabId, expression };
  };
  const logEvents = [];
  const ext = makeExtension({ hub, adapter, timers, logEvents,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' } });
  await ext.connection.ensureConnected(); await flush();
  await hub.request('vivaldi-dell', 'claim', { site: 'muse', tabId: 71 });

  // Frequent switching x30 alternating SPA/full: every landing exact.
  for (let i = 0; i < 30; i += 1) {
    const id = i % 2 ? 'bbb' : 'aaa';
    const pending = hub.request('vivaldi-dell', 'navigate', { site: 'muse', url: `https://muse.ai/thread/${id}` });
    await flush(); await timers.advance(300); await flush();
    const out = await pending;
    assert.equal(out.url, `https://muse.ai/thread/${id}`, `switch ${i}`);
    assert.equal(adapter.tabs.get(71).url, out.url);
  }
  // Structured dispatch logs: op/req/site/ms/result, no params leaked.
  const navLogs = logEvents.filter((e) => e.message.startsWith('op=navigate '));
  assert.ok(navLogs.length >= 30, `navigate logs ${navLogs.length}`);
  assert.ok(navLogs.every((e) => /req=h-\d+ site=muse ms=\d+ result=ok/.test(e.message)), navLogs[0]?.message);
  assert.ok(navLogs.some((e) => e.message.includes('via=spa')));
  assert.ok(navLogs.some((e) => e.message.includes('via=full')));

  // Concurrent navigates: both settle, final page is one of the targets,
  // no hang, no cross-response (each answer matches its own request or
  // reports the landed URL).
  const p1 = hub.request('vivaldi-dell', 'navigate', { site: 'muse', url: 'https://muse.ai/thread/aaa' });
  const p2 = hub.request('vivaldi-dell', 'navigate', { site: 'muse', url: 'https://muse.ai/thread/bbb' });
  await flush(); await timers.advance(1000); await flush();
  const [o1, o2] = await Promise.all([p1, p2]);
  assert.ok(['https://muse.ai/thread/aaa', 'https://muse.ai/thread/bbb'].includes(o1.url));
  assert.ok(['https://muse.ai/thread/aaa', 'https://muse.ai/thread/bbb'].includes(o2.url));

  // Drop mid-switch then reconnect: switch after reconnect lands exact.
  hub.drop('vivaldi-dell'); await flush();
  await timers.advance(1500); await flush(); // backoff reconnect
  assert.equal(ext.connection.state, 'connected');
  const pending = hub.request('vivaldi-dell', 'navigate', { site: 'muse', url: 'https://muse.ai/thread/bbb' });
  await flush(); await timers.advance(300); await flush();
  assert.equal((await pending).url, 'https://muse.ai/thread/bbb');
  ext.connection.stop();
});

await test('stress: old extension unknown method + eval error logs carry code/ms, no secrets', async () => {
  const timers = new FakeTimers();
  const hub = new MockHub({ tokens: { ['a'.repeat(64)]: null } });
  const logEvents = [];
  const ext = makeExtension({ hub, adapter: new FakeAdapter([{ id: 72, url: 'https://muse.ai/' }]),
    timers, logEvents,
    config: { hubUrl: 'ws://x/api/ext', token: 'a'.repeat(64), browserId: 'vivaldi-dell' } });
  await ext.connection.ensureConnected(); await flush();
  await assert.rejects(hub.request('vivaldi-dell', 'future_method_v99', { site: 'muse' }),
    (e) => e.code === 'unknown_method' && /请升级/.test(e.message));
  assert.ok(logEvents.some((e) => e.message.includes('未知方法 future_method_v99')));
  assert.ok(!JSON.stringify(logEvents).includes('a'.repeat(64)), 'token never in logs');
  ext.connection.stop();
});


await test('api probe: skeleton only, no values, coalesce, stop restores', async () => {
  const win = fakeWindow('https://muse.ai', '/thread/123e4567-e89b-12d3-a456-426614174000');
  win.location.host = 'muse.ai';
  win.location.href = 'https://muse.ai/thread/123e4567-e89b-12d3-a456-426614174000';
  const secret = 's3cr3t-message-body';
  const origFetch = async () => ({
    status: 200,
    headers: { get: (k) => (k === 'content-type' ? 'application/json' : null) },
    clone() {
      return { text: async () => JSON.stringify({ threads: [{ id: 'abc', title: secret }], total: 1 }) };
    },
  });
  win.fetch = origFetch;
  class FakeWS {
    constructor(url) { this.url = url; this.listeners = {}; }
    addEventListener(type, fn) { this.listeners[type] = fn; }
    send() {}
  }
  FakeWS.OPEN = 1;
  win.WebSocket = FakeWS;
  const sandbox = { window: win, location: win.location, URL, Date, JSON, Map, Set };
  win.__abPageGeneration = 'gen-1';
  loadPageScript('api-probe.js', sandbox);
  const lines = () => win.posts.filter(([d]) => d.__abApiProbe === 1).map(([d]) => d.line);
  assert.ok(lines()[0].includes('probe on muse.ai/thread/:id'), lines().join(' | '));

  const res = await win.fetch(
    'https://muse.ai/api/threads/123e4567-e89b-12d3-a456-426614174000/messages?token=abc&limit=5',
    { method: 'POST', body: JSON.stringify({ content: secret }) });
  assert.equal(res.status, 200, 'original response passes through');
  await flush();
  const fetchLine = lines().find((l) => l.startsWith('fetch POST'));
  assert.ok(fetchLine.includes('muse.ai/api/threads/:id/messages?token&limit'), fetchLine);
  assert.ok(fetchLine.includes('-> 200'), fetchLine);
  assert.ok(fetchLine.includes('req={content:string(19)}'), fetchLine);
  assert.ok(fetchLine.includes('res={threads:array(1)[{id:string(3),title:string(19)}],total:number}'), fetchLine);
  assert.ok(!lines().join(' ').includes(secret), 'no body values in probe lines');
  assert.ok(!lines().join(' ').includes('426614174000'), 'no ids in probe lines');

  // Repeat shape within the coalesce window is suppressed.
  await win.fetch('https://muse.ai/api/threads/123e4567-e89b-12d3-a456-426614174000/messages?token=abc&limit=5',
    { method: 'POST', body: JSON.stringify({ content: secret }) });
  await flush();
  assert.equal(lines().filter((l) => l.startsWith('fetch POST')).length, 1, 'coalesced');

  // WebSocket open/message/send shapes.
  const ws = new win.WebSocket('wss://muse.ai/ws/chat?session=xyz');
  ws.listeners.message({ data: JSON.stringify({ type: 'delta', text: secret }) });
  ws.send(JSON.stringify({ type: 'ping' }));
  assert.ok(lines().some((l) => l === 'ws open muse.ai/ws/chat?session'), lines().join(' | '));
  assert.ok(lines().some((l) => l.includes('ws msg muse.ai/ws/chat?session {type:string(5),text:string(19)}')), lines().join(' | '));
  assert.ok(lines().some((l) => l.includes('ws send muse.ai/ws/chat?session {type:string(4)}')), lines().join(' | '));
  assert.ok(!lines().join(' ').includes(secret));

  // Stop (matching generation) restores originals and goes silent.
  win.dispatch('message', {
    source: win, origin: 'https://muse.ai',
    data: { __abApiProbeStop: 1, generation: 'gen-1' },
  });
  assert.equal(win.fetch, origFetch, 'fetch restored');
  assert.equal(win.WebSocket, FakeWS, 'WebSocket restored');
  const before = lines().length;
  await win.fetch('https://muse.ai/api/x');
  await flush();
  assert.equal(lines().length, before, 'silent after stop');
});

await test('api probe toggle: claim-only lines, inject flag, stop on disable', async () => {
  const adapter = new FakeAdapter([{ id: 41, url: 'https://muse.ai/', title: 'Muse' }]);
  const logEvents = [];
  const tabs = new TabManager(adapter, {
    sendEvent: () => true,
    logEvent: (level, category, message) => logEvents.push({ level, category, message }),
  });
  await tabs.claim({ site: 'muse', tabId: 41 });
  await observerIdle(tabs);
  assert.deepEqual(adapter.injectProbeFlags, [false], 'probe off by default');

  // Lines dropped while disabled and from non-claim tabs.
  assert.equal(await tabs.onApiProbe(41, 'fetch GET muse.ai/api/x -> 200'), false);
  await tabs.setProbeEnabled(true);
  await observerIdle(tabs);
  assert.equal(adapter.injectProbeFlags.at(-1), true, 'enabling reinjects with probe');
  assert.equal(await tabs.onApiProbe(99, 'fetch GET muse.ai/api/x -> 200'), false);
  assert.equal(await tabs.onApiProbe(41, 'fetch GET muse.ai/api/x -> 200'), true);
  assert.deepEqual(logEvents.at(-1),
    { level: 'info', category: 'api', message: 'fetch GET muse.ai/api/x -> 200' });

  // Phase 6: refresh flood exhausts the 120/min gate, but send-class
  // lines are exempt and the first drop is reported, not silent.
  for (let i = 0; i < 130; i += 1) {
    await tabs.onApiProbe(41, `ws msg hatch.metaaivm.com/v1/noise bytes(${i})`);
  }
  assert.equal(await tabs.onApiProbe(41, 'ws msg hatch.metaaivm.com/v1/noise bytes(999)'), false,
    'non-priority dropped once gate is full');
  assert.ok(logEvents.some((e) => e.message.includes('diag probe-gate full')),
    'gate drop reported once');
  assert.equal(await tabs.onApiProbe(41,
    '[locate] [store] sendRequest#1 name=chat.stream paramsKeys=[session_id,text]'), true,
  'chat.* send line exempt from gate');
  assert.equal(await tabs.onApiProbe(41,
    '[locate] [store] send-miss? trigger=pendingSend'), true,
  'send-miss diag exempt from gate');

  await tabs.setProbeEnabled(false);
  await observerIdle(tabs);
  assert.deepEqual(adapter.stopProbeCalls, [41], 'disabling stops only the probe');
  assert.equal(await tabs.onApiProbe(41, 'fetch GET muse.ai/api/y -> 200'), false);
});


await test('muse locate+store probe: ws stacks, store structure, changed keys, no values', async () => {
  const win = fakeWindow('https://muse.ai', '/');
  win.location.href = 'https://muse.ai/';
  win.document = { readyState: 'loading' };
  const origFetch = async () => ({ status: 200 });
  win.fetch = origFetch;
  class FakeWS {
    constructor(url) { this.url = url; this.listeners = {}; }
    addEventListener(type, fn) { this.listeners[type] = fn; }
    send() {}
    close() {}
  }
  win.WebSocket = FakeWS;
  // Phase 2: fake zustand store + gateway globals with secret values
  // that must never appear in [store] lines (structure only).
  let storeState = {
    threads: [{ id: 'thread-secret-id', title: 'SECRET-TITLE', updatedAt: 1 }],
    currentThreadId: 'thread-secret-id',
    authToken: 'SECRETTOKEN',
    busy: false,
    sendMessage: function sendMessage(text, opts) { return text; },
    gateway: { client: { request: function request(method) { return method; } } },
  };
  let storeListener = null;
  win.__hatch_store__ = {
    getState: () => storeState,
    setState: () => {},
    getInitialState: () => storeState,
    subscribe: (fn) => { storeListener = fn; return () => { storeListener = null; }; },
  };
  win.__HATCH_GATEWAY_INIT__ = { version: 1, authToken: 'SECRETTOKEN', gatewayUrl: 'wss://x' };
  // Phase 3: descriptors catalogue + getSnapshot + populated chat,
  // all seeded with secrets/ids/titles/bodies that must not leak.
  const MSG_ID = '123e4567-e89b-12d3-a456-426614174000';
  storeState = {
    ...storeState,
    chat: {
      messageIds: [MSG_ID],
      messagesById: { [MSG_ID]: { id: MSG_ID, role: 'user', content: 'SECRET-BODY', seq: 1 } },
      threadTitlesBySession: { [MSG_ID]: 'SECRET-TITLE' },
      isStreaming: false,
    },
    activity: { currentChatSessionId: MSG_ID, snapshotPendingApprovalsById: {} },
    composer: { inputValue: '', pendingAttachments: [], pendingSend: null },
  };
  win.__hatch_store__.getState = () => storeState;
  // Phase 4: shared snapshot with sendRequest/onEvent/onClientInvoke;
  // page holds this reference before the probe loads.
  let eventCb = null;
  const snap = {
    status: 'ready',
    isConnected: true,
    connectionState: 'connected',
    client: { request: function request(method) { return method; } },
    sendRequest: async (method, params, opts) => ({ ok: true, echo: params && params.text, id: MSG_ID }),
    onEvent: (name, cb) => { eventCb = cb; return () => {}; },
    onClientInvoke: (name, cb) => () => {},
    ensureLiveConnection: () => {},
  };
  const origSendRequest = snap.sendRequest;
  win.__hatchEarlyGatewayRuntimeState = {
    activeRuntime: {
      send: function send() {},
      getSnapshot: () => snap,
      subscribe: (cb) => { cb(snap); return () => {}; },
    },
    descriptors: new Map([['k1', {
      version: 2, queryKey: ['chat', MSG_ID], staleTimeMs: 5000,
      request: { method: 'chat.stream', params: { session_id: MSG_ID, text: 'SECRET-BODY' }, resultMode: 'stream', clientParams: [] },
      dependency: { sendWithDependency: true }, clientPreloads: [],
    }]]),
  };
  win.__HATCH_GATEWAY_QUERY_QUEUE__ = [];
  const sandbox = { window: win, document: win.document, location: win.location, URL, Date, JSON, Map, Set, ArrayBuffer, Blob, setInterval, clearInterval, setTimeout, clearTimeout };
  loadPageScript('muse-locate.js', sandbox);
  const lines = () => win.posts.filter(([d]) => d.__abApiProbe === 1).map(([d]) => d.line);
  const ws = new win.WebSocket('wss://hatch.metaaivm.com/v1/noise?vm_id=1&auth_token=SECRETTOKEN&request_id=2');
  ws.send(new Uint8Array([1, 2, 3]));
  assert.ok(lines().some((l) => l.includes('[locate] ws#1 construct hatch.metaaivm.com/v1/noise?vm_id&auth_token&request_id')), lines().join(' | '));
  assert.ok(lines().some((l) => l.includes('ws#1 send#1 bytes(3)')), lines().join(' | '));
  assert.ok(!lines().join(' ').includes('SECRETTOKEN'), 'no token values in locate lines');

  // Store dump on demand: keys/types/functions only.
  win.dispatch('message', { source: win, origin: 'https://muse.ai', data: { __abStoreDump: 1 } });
  const storeLines = lines().filter((l) => l.includes('[store]'));
  assert.ok(storeLines.some((l) => l.includes('state topKeys(9)') && l.includes('threads')), storeLines.join(' | '));
  // Phase 3: descriptors method catalogue, getSnapshot, populated chat.
  assert.ok(storeLines.some((l) => l.includes('descriptors count=1')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('desc[0]') && l.includes('method=chat.stream') && l.includes('paramsKeys=[session_id,text]') && l.includes('resultMode=stream')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('activeRuntime.getSnapshot()=') && l.includes('status:string(5)')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('populated(dump) messageIds=1')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('populated message[0]=') && l.includes('role:string(4)') && l.includes('content:string(11)')), storeLines.join(' | '));
  assert.ok(!lines().join(' ').includes('SECRET-BODY'), 'no bodies in phase-3 lines');
  assert.ok(!lines().join(' ').includes(MSG_ID), 'no uuid ids in phase-3 lines');
  assert.ok(storeLines.some((l) => l.includes('state.threads=array(1)[{id:string(16),title:string(12),updatedAt:number}]')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('state.authToken=string')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('state fns(') && l.includes('state.sendMessage=fn:sendMessage/2')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('state.gateway.client.request=fn:request/1')), storeLines.join(' | '));
  assert.ok(storeLines.some((l) => l.includes('__HATCH_GATEWAY_INIT__=') && l.includes('authToken:string')), storeLines.join(' | '));
  assert.ok(!lines().join(' ').includes('SECRET-TITLE'), 'no titles in store lines');
  assert.ok(!lines().join(' ').includes('thread-secret-id'), 'no ids in store lines');
  assert.ok(!lines().join(' ').includes('SECRETTOKEN'), 'no token values in store lines');

  // Subscription reports changed top-level keys (switch/send signal).
  assert.equal(typeof storeListener, 'function', 'subscribed to store');
  const prev = storeState;
  storeState = { ...prev, currentThreadId: 'other-id', busy: true };
  storeListener(storeState, prev);
  await new Promise((r) => setTimeout(r, 800));
  assert.ok(lines().some((l) => l.includes('[store] changed keys=[currentThreadId,busy]')), lines().join(' | '));
  assert.ok(!lines().join(' ').includes('other-id'), 'no ids in changed lines');

  // Phase 4: sendRequest/onEvent wrapping. Call through the
  // pre-held snapshot reference (in-place wrap) and a re-fetched one.
  assert.ok(lines().some((l) => l.includes('gateway hooks installed')), lines().join(' | '));
  const res = await snap.sendRequest('chat.send', { session_id: MSG_ID, text: 'SECRET-BODY' }, { timeoutMs: 5000 });
  assert.equal(res.ok, true, 'sendRequest result passes through');
  const snap2 = win.__hatchEarlyGatewayRuntimeState.activeRuntime.getSnapshot();
  await snap2.sendRequest({ method: 'session.create', params: { title: 'SECRET-TITLE' } }, null, { flag: true });
  snap.onEvent('chat.event', () => {});
  assert.equal(typeof eventCb, 'function', 'onEvent callback registered');
  eventCb({ type: 'message', body: 'SECRET-BODY', session_id: MSG_ID });
  await new Promise((r) => setTimeout(r, 50));
  const p4 = lines().filter((l) => l.includes('[store]'));
  assert.ok(p4.some((l) => l.includes('sendRequest#1 name=chat.send') && l.includes('paramsKeys=[session_id,text]')), p4.join(' | '));
  assert.ok(p4.some((l) => l.includes('sendRequest result#1 name=chat.send') && l.includes('ok:boolean')), p4.join(' | '));
  assert.ok(p4.some((l) => l.includes('name=session.create') && l.includes('paramsKeys=[title]')), p4.join(' | '));
  assert.ok(p4.some((l) => l.includes('onEvent#1 name=chat.event')), p4.join(' | '));
  assert.ok(p4.some((l) => l.includes('onEvent cb#1 name=chat.event')), p4.join(' | '));
  // Phase 5: priority result skeletons are never rate-limited.
  for (let i = 0; i < 5; i += 1) await snap.sendRequest('sessions.list', { include_peer_sidechats: true });
  await new Promise((r) => setTimeout(r, 50));
  const pri = lines().filter((l) => l.includes('sendRequest result#') && l.includes('name=sessions.list'));
  assert.ok(pri.length >= 5, `priority results uncapped, got ${pri.length}: ${pri.join(' | ')}`);
  assert.ok(!lines().join(' ').includes('SECRET-BODY'), 'no bodies in phase-4 lines');
  assert.ok(!lines().join(' ').includes('SECRET-TITLE'), 'no titles in phase-4 lines');
  assert.ok(!lines().join(' ').includes(MSG_ID), 'no uuid ids in phase-4 lines');

  // Phase 6: registration flood is first-per-name only.
  for (let i = 0; i < 5; i += 1) snap.onEvent('ui.navigate.chat', () => {});
  assert.equal(lines().filter((l) => l.includes('onEvent#') && l.includes('name=ui.navigate.chat')).length, 1,
    'onEvent registration reported once per name');

  // Phase 6: runtime replacement via global assignment is hooked at
  // assignment time (trap), before page code captures sendRequest;
  // chat.* calls/results are never rate-limited.
  const snapB = {
    isConnected: true,
    sendRequest: async (method) => ({ ok: true, method }),
    onEvent: () => () => {},
    onClientInvoke: () => () => {},
  };
  win.__hatchEarlyGatewayRuntimeState = {
    activeRuntime: { getSnapshot: () => snapB, subscribe: () => () => {} },
    descriptors: new Map(),
  };
  assert.ok(lines().some((l) => l.includes('runtime-state assigned')), lines().join(' | '));
  assert.ok(lines().some((l) => l.includes('gateway hooks installed rt#')), lines().join(' | '));
  const capturedSend = win.__hatchEarlyGatewayRuntimeState.activeRuntime.getSnapshot().sendRequest;
  for (let i = 0; i < 6; i += 1) await capturedSend('chat.stream', { text: 'SECRET-BODY' });
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(lines().filter((l) => /sendRequest#\d+ name=chat\.stream/.test(l)).length, 6,
    'chat.* calls uncapped on replaced runtime');
  assert.equal(lines().filter((l) => /sendRequest result#\d+ name=chat\.stream/.test(l)).length, 6,
    'chat.* results uncapped on replaced runtime');

  // Phase 6: activeRuntime replacement on the same state object.
  const snapC = { sendRequest: async () => ({ ok: true }), onEvent: () => () => {}, onClientInvoke: () => () => {} };
  win.__hatchEarlyGatewayRuntimeState.activeRuntime = {
    getSnapshot: () => snapC, subscribe: () => () => {},
  };
  assert.ok(lines().some((l) => l.includes('runtime replaced via=activeRuntime-set')), lines().join(' | '));
  await snapC.sendRequest('chat.send', { text: 'SECRET-BODY' });
  assert.ok(lines().some((l) => l.includes('name=chat.send')), 'replaced activeRuntime snapshot wrapped');

  // Phase 6: send-signal + send-miss when pendingSend flips with no
  // chat.* sendRequest around it (bypassed entry).
  const prevSend = storeState;
  storeState = {
    ...prevSend,
    composer: { inputValue: '', pendingAttachments: [], pendingSend: { text: 'SECRET-BODY', session_id: MSG_ID } },
    chat: { ...prevSend.chat, isExpectingBotResponse: true },
  };
  // Age out the chat.send above so the miss check is deterministic:
  // it fired <2s ago, so wait past the 2s window before signalling.
  await new Promise((r) => setTimeout(r, 2100));
  storeListener(storeState, prevSend);
  assert.ok(lines().some((l) => l.includes('send-signal trigger=pendingSend')
    && l.includes('text:string(11)')), lines().join(' | '));
  await new Promise((r) => setTimeout(r, 1200));
  assert.ok(lines().some((l) => l.includes('send-miss? trigger=pendingSend')), lines().join(' | '));
  assert.ok(!lines().join(' ').includes('SECRET-BODY'), 'no bodies in phase-6 lines');
  assert.ok(!lines().join(' ').includes(MSG_ID), 'no uuid ids in phase-6 lines');

  win.dispatch('message', { source: win, origin: 'https://muse.ai', data: { __abApiProbeStop: 1 } });
  assert.equal(win.WebSocket, FakeWS, 'WebSocket restored');
  assert.equal(win.fetch, origFetch, 'fetch restored');
  assert.equal(snap.sendRequest, origSendRequest, 'sendRequest unwrapped on stop');
});

await test('hark api script: list/send/history shapes via fake fetch, errors surface', async () => {
  const code = readFileSync(new URL('../../page/hark/api.js', import.meta.url), 'utf8');
  const calls = [];
  const run = async (req, handler) => {
    const sandbox = {
      window: {}, Intl, URLSearchParams, crypto: { randomUUID: () => 'uuid-1' },
      fetch: async (url, opts = {}) => {
        calls.push([opts.method || 'GET', String(url), opts.body ? JSON.parse(opts.body) : null]);
        const r = handler(String(url), opts);
        return { ok: r.status < 400, status: r.status, statusText: '', headers: { get: () => 'application/json' },
          text: async () => JSON.stringify(r.json), arrayBuffer: async () => new ArrayBuffer(0) };
      },
    };
    const out = await vm.runInNewContext(code.replace('{{=req}}', JSON.stringify(req)), sandbox);
    return JSON.parse(out);
  };
  const list = await run({ op: 'list' }, (url) => url.includes('/main')
    ? { status: 200, json: { conversationId: 'main-id' } }
    : { status: 200, json: { conversations: [{ id: 'main-id', title: 'x' }] } });
  assert.equal(list.mainId, 'main-id');
  const hist = await run({ op: 'history', id: 'c1' }, () => ({ status: 200, json: {
    log: [{ id: 'm1', kind: 'message' }], messages: { m1: { id: 'm1', role: 'user', content: 'hi', timestamp: 1700000000000 } },
    hasMore: true, older: { hasMore: true, cursor: { id: 'm1', createdAt: 1700000000000 } },
  } }));
  assert.equal(hist.messages[0].text, 'hi');
  assert.equal(hist.cursor.id, 'm1');
  const err = await run({ op: 'rename', id: 'c1', title: 't' }, () => ({ status: 401, json: { error: 'unauthorized' } }));
  assert.ok(err.error.includes('401') && err.error.includes('unauthorized'), err.error);
  assert.equal(err.outcome, 'rejected', 'answered 4xx write is rejected');
  // Hub-generated stable idempotency keys are used verbatim (P0-5),
  // not re-minted in-page per attempt.
  calls.length = 0;
  const sent = await run(
    { op: 'send', id: 'c1', message: 'hi', idempotencyKey: 'hub-key-1', responseMessageId: 'hub-resp-1' },
    (url) => url.includes('get-session')
      ? { status: 200, json: { user: { id: 'u1' } } }
      : { status: 200, json: { messageId: 'm1', conversationId: 'c1' } });
  assert.equal(sent.messageId, 'm1');
  const sendBody = calls.find(([m, u]) => m === 'POST' && u.includes('/messages/send'))[2];
  assert.equal(sendBody.idempotencyKey, 'hub-key-1');
  assert.equal(sendBody.responseMessageId, 'hub-resp-1');
  // 5xx after issuing a send may have committed: outcome=unknown.
  const unknown = await run(
    { op: 'send', id: 'c1', message: 'hi', idempotencyKey: 'hub-key-2', responseMessageId: 'hub-resp-2' },
    (url) => url.includes('get-session')
      ? { status: 200, json: { user: { id: 'u1' } } }
      : { status: 503, json: { error: 'upstream' } });
  assert.equal(unknown.outcome, 'unknown', '5xx send is outcome=unknown, do not resend');
});


await test('muse api script: borrowed-connection list/history/send/decide/delete, create closed, ctx capture', async () => {
  const code = readFileSync(new URL('../../page/muse/api.js', import.meta.url), 'utf8');
  const calls = [];
  const events = {};
  const storage = {};
  // One shared window across runs: capture tap + localStorage persist
  // like a real page that stays loaded between hub evals.
  const win = {
    __hatchEarlyGatewayRuntimeState: {
      activeTargetKey: 'tk-1',
      activeRuntime: {
        getSnapshot: () => ({
          isConnected: true, connectionState: 'connected',
          sendRequest: async (name, params, opts) => { calls.push([name, params, opts]); return handler(name, params); },
          onEvent: (name, fn) => { events[name] = fn; },
        }),
      },
    },
    __hatch_store__: {
      getState: () => ({
        chat: { isStreaming: true, isExpectingBotResponse: false, messageIds: ['m1'], threadTitlesBySession: { s1: 'Deploy' } },
        activity: { agentActivityText: 'working', snapshotPendingApprovalsById: { a1: {} }, currentChatSessionId: 's1' },
        composer: { pendingSend: null },
      }),
    },
  };
  let handler = () => ({});
  const run = async (req, h) => {
    handler = h;
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/thread/s1', pathname: '/thread/s1' },
      localStorage: {
        getItem: (k) => (k in storage ? storage[k] : null),
        setItem: (k, v) => { storage[k] = String(v); },
      },
      crypto: { randomUUID: () => 'hint-uuid-1' },
    };
    const out = await vm.runInNewContext(code.replace('{{=req}}', JSON.stringify(req)), sandbox);
    return JSON.parse(out);
  };
  const list = await run({ op: 'list' }, () => ({ sessions: [
    { session_id: 'main-1', title: 'Main chat', is_primary: true, is_thread: false, status: 'idle' },
    { session_id: 's1', title: 'Deploy', is_thread: true, unread_count: 2 },
    { session_id: 's2', title: 'Fix Word', is_thread: true },
    { session_id: 's3', title: 'Old', archived: true },
  ] }));
  assert.equal(list.sessions.length, 4);
  assert.equal(list.sessions[0].isPrimary, true);
  assert.equal(list.sessions[1].unreadCount, 2);
  assert.equal(calls[0][1].include_peer_sidechats, true);
  assert.equal(calls[0][2].expectedGatewayTargetKey, 'tk-1');
  const hist = await run({ op: 'history', sessionId: 's1', limit: 50 }, () => ({ channel: 'web', chat_events: [
    { message_id: 'm1', agent_id: null, display_text: 'hi', event_name: 'message.created', chat_context: { chat_id: 's1', chat_kind: 'thread' } },
    { message_id: 'm2', agent_id: 'agent-1', fallback_text: 'hello', event_name: 'delta.presentation', data: { images: [{ label: 'a.png' }] } },
    // Fake-widget regression: no real text -> no placeholder card.
    { message_id: 'w1', agent_id: 'agent-1', display_text: '', fallback_text: '', event_name: 'delta.presentation', kind: 'widget' },
    { message_id: 'w2', agent_id: 'agent-1', display_text: '交互式内容无法在此显示，请在原页面查看', event_name: 'delta.presentation', kind: 'widget' },
    { message_id: 'w3', agent_id: 'agent-1', display_text: 'Add support for agent-browse-bridge', display_text_ready: false, event_name: 'delta.presentation', kind: 'widget' },
    { message_id: 'w4', agent_id: 'agent-1', display_text: 'hidden thing', visibility: 'hidden', event_name: 'delta.presentation' },
    { message_id: 'w5', agent_id: 'agent-1', display_text: 'state', event_name: 'widget.state_updated' },
    // Widget with real text -> ordinary message, kind cleared.
    { message_id: 'w6', agent_id: 'agent-1', fallback_text: '选项摘要文本', event_name: 'delta.presentation', kind: 'widget' },
    // Real choice selector: options inside data.widget, question as text.
    { message_id: 'c1', agent_id: 'agent-1', display_text: '选哪个方案？', event_name: 'delta.presentation', kind: 'widget',
      data: { widget: { widget_id: 'wg1', options: [{ label: '方案 A' }, { label: '方案 B' }] } } },
    // Options as plain strings, already selected via widget state.
    { message_id: 'c2', agent_id: 'agent-1', display_text: '', event_name: 'delta.presentation',
      data: { title: '继续吗？', options: ['继续', '停止'], state: { selectedText: '继续' } } },
    // April acceptance: adjacent assistant order, same minute then
    // no timestamp, then single-option dashed quick-reply selector.
    { message_id: 'a-compact', agent_id: 'agent-1', display_text: '已压缩，boss。', occurred_at_ms: 1766670000000, event_name: 'delta.presentation' },
    { message_id: 'a-next', agent_id: 'agent-1', display_text: '下一步：是否建议来一轮优化', event_name: 'delta.presentation' },
    { message_id: 'a-choice', agent_id: 'agent-1', display_text: '建议，boss，但先测量后优化。', event_name: 'delta.presentation',
      data: { widget: { options: [{ label: '来一轮性能优化' }] } } },
    // 2026-12-26 live: muse's inline widget anchor at the end of the text, selector as the NEXT event
    // -> one row (text without the raw token + the card), like the page renders it.
    { message_id: 'a-anchor', agent_id: 'agent-1', display_text: '三个方案已列好，选一个：[[hatch_widget:widget-e57d]]', event_name: 'delta.presentation' },
    { message_id: 'a-sel', agent_id: 'agent-1', display_text: '', event_name: 'delta.presentation', kind: 'widget',
      data: { widget: { widget_id: 'widget-e57d', options: [{ label: '方案 A' }, { label: '方案 B' }, { label: '方案 C' }] } } },
    // Anchor whose widget event never comes (filtered/hidden): token stripped, text kept.
    { message_id: 'a-orphan', agent_id: 'agent-1', display_text: '结果见下。[[hatch_widget:widget-zzz]]', event_name: 'delta.presentation' },
  ], has_more: true, transcript_revision: 7 }));
  assert.equal(hist.messages[0].role, 'user', 'agent_id null + display_text = user event');
  assert.equal(hist.messages[0].text, 'hi');
  assert.equal(hist.messages[1].role, 'assistant');
  assert.equal(hist.messages[1].attachments[0].name, 'a.png');
  assert.equal(hist.messages.length, 10, 'empty/placeholder/not-ready/hidden/state widget events skipped; anchor+selector folded into one row');
  assert.equal(hist.messages[2].text, '选项摘要文本');
  assert.equal(hist.messages[2].kind, '', 'widget text renders as ordinary message, no fake card');
  assert.ok(hist.messages.every((m) => m.kind !== 'widget'));
  assert.deepEqual(hist.messages[3].approval.options, ['方案 A', '方案 B'], 'choice options extracted verbatim');
  assert.equal(hist.messages[3].approval.kind, 'choice');
  assert.equal(hist.messages[3].approval.messageId, 'c1');
  assert.equal(hist.messages[3].approval.selected, null);
  assert.deepEqual(hist.messages[4].approval.options, ['继续', '停止']);
  assert.equal(hist.messages[4].text, '继续吗？', 'question title kept when display_text empty');
  assert.equal(hist.messages[4].approval.selected, '继续', 'selected state mapped');
  assert.deepEqual(hist.messages.slice(5).map((m) => m.id), ['a-compact', 'a-next', 'a-choice', 'a-anchor', 'a-orphan'],
    'chat_events server order preserved (same-minute/no-ts never re-sorted)');
  assert.deepEqual(hist.messages[7].approval.options, ['来一轮性能优化'],
    'single-option quick-reply card extracted, not dropped');
  assert.equal(hist.messages[8].text, '三个方案已列好，选一个：', 'inline widget anchor token never shown');
  assert.deepEqual(hist.messages[8].approval.options, ['方案 A', '方案 B', '方案 C'], 'selector event folded into the text row');
  assert.equal(hist.messages[8].approval.messageId, 'a-sel', 'decide still addresses the widget event');
  assert.equal(hist.messages[9].text, '结果见下。', 'orphan anchor stripped');
  assert.equal(hist.messages[9].approval, null);
  assert.equal(hist.hasMore, true);
  const act = await run({ op: 'activity' }, () => ({}));
  assert.equal(act.busy, true);
  assert.equal(act.known, true);
  assert.equal(act.awaiting, 'approval');
  assert.equal(typeof events['delta.presentation'], 'function', 'event tap subscribed');
  // Session-scoped activity (PR #14): page shows s1 streaming with a
  // pending approval; bound s2 must inherit neither, and with no
  // delta of its own its state is UNKNOWN (known=false), not idle.
  const actS2 = await run({ op: 'activity', sessionId: 's2' }, () => ({}));
  assert.equal(actS2.busy, false);
  assert.equal(actS2.known, false, 'no delta = unknown, never idle');
  assert.equal(actS2.awaiting, '');
  assert.equal(actS2.pendingApprovals, 0);
  assert.equal(actS2.sessionScoped, true);
  // Bound Main while the page shows a thread: also unknown, the
  // side chat's streaming/approval must not leak into Main.
  const actMain = await run({ op: 'activity', main: true }, () => ({}));
  assert.equal(actMain.busy, false);
  assert.equal(actMain.known, false, 'Main bound off-page = unknown');
  assert.equal(actMain.pendingApprovals, 0);
  // Exact session keeps the store signals.
  const actS1 = await run({ op: 'activity', sessionId: 's1' }, () => ({}));
  assert.equal(actS1.busy, true);
  assert.equal(actS1.known, true);
  assert.equal(actS1.awaiting, 'approval');
  // s2's own recent delta proves busy; a stale delta is unknown again.
  events['delta.presentation']({ session_id: 's2', seq: 1, message_id: 'd1' });
  const actS2Busy = await run({ op: 'activity', sessionId: 's2' }, () => ({}));
  assert.equal(actS2Busy.busy, true);
  assert.equal(actS2Busy.known, true);
  win.__abMuseTap.lastDelta.s2.at -= 20000;
  const actS2Stale = await run({ op: 'activity', sessionId: 's2' }, () => ({}));
  assert.equal(actS2Stale.busy, false);
  assert.equal(actS2Stale.known, false, 'stale delta = unknown, not idle');
  // Runtime/snapshot replacement (reconnect/idle release): tap must
  // re-subscribe on the new snapshot, not stay on the dead one.
  const events2 = {};
  win.__hatchEarlyGatewayRuntimeState.activeRuntime = {
    getSnapshot: () => ({ isConnected: true, connectionState: 'connected',
      sendRequest: async (name, params, opts) => { calls.push([name, params, opts]); return handler(name, params); },
      onEvent: (name, fn) => { events2[name] = fn; } }),
  };
  await run({ op: 'activity', sessionId: 's1' }, () => ({}));
  assert.equal(typeof events2['delta.presentation'], 'function',
    'tap re-subscribes after snapshot replacement');
  // probe carries the same scoping.
  const probeS2 = await run({ op: 'probe', sessionId: 's2' }, () => ({}));
  assert.equal(probeS2.activity.known, false);
  assert.equal(probeS2.activity.pendingApprovals, 0);
  // Page's own calls feed the capture tap (node.register + subscribe +
  // a page chat.stream), exactly as April's logs showed them.
  const snap = win.__hatchEarlyGatewayRuntimeState.activeRuntime.getSnapshot();
  handler = () => ({ node_id: 'node-1', status: 'registered' });
  await snap.sendRequest('node.register', { node_id: 'node-1', display_name: 'x', platform: 'browser', commands_v2: { ping: {} } });
  handler = () => ({ subscribed: true });
  await snap.sendRequest('chat.subscribe', { after_stream_seq: 0, after_chat_event_seq: 0, capabilities: ['cap-a', 'cap-b'], session_id: 's1' });
  handler = () => ({ channel: 'web', is_thread: true, message_id: 'pm1', session_id: 's1' });
  await snap.sendRequest('chat.stream', { message: 'page msg', node_id: 'node-1', capabilities: ['cap-a'], session_id: 's1', timezone: 'Asia/Shanghai' });
  assert.ok(storage.__abMuseSendCtx.includes('node-1'), 'ctx persisted');
  assert.ok(!storage.__abMuseSendCtx.includes('page msg'), 'no message body persisted');
  // Hub send reuses captured node_id/capabilities verbatim.
  calls.length = 0;
  const send = await run({ op: 'send', text: 'hello hub', sessionId: 's1' },
    () => ({ channel: 'web', is_thread: true, message_id: 'm9', reply_to_message_id: 'm8', session_id: 's1' }));
  assert.equal(send.messageId, 'm9');
  assert.equal(send.hadNodeId, true);
  assert.equal(calls[0][0], 'chat.stream');
  assert.equal(calls[0][1].node_id, 'node-1');
  assert.deepEqual(calls[0][1].capabilities, ['cap-a'], 'stream caps verbatim, not subscribe caps');
  assert.equal(calls[0][1].session_id, 's1');
  assert.equal(calls[0][1].timezone, 'Asia/Shanghai');
  assert.equal(calls[0][1].message_hint_id, 'hint-uuid-1', 'fallback mint only without a hub hint');
  calls.length = 0;
  await run({ op: 'send', text: 'hello again', sessionId: 's1', messageHintId: 'hub-hint-1' },
    () => ({ channel: 'web', is_thread: true, message_id: 'm10', session_id: 's1' }));
  assert.equal(calls[0][1].message_hint_id, 'hub-hint-1', 'hub-generated hint id used verbatim (P0-5)');
  // Explicit Main scope resolves the primary session_id first.
  calls.length = 0;
  const sendMain = await run({ op: 'send', text: 'hi main', main: true }, (name) => name === 'sessions.list'
    ? { sessions: [{ session_id: 'main-1', is_primary: true, is_thread: false }] }
    : { channel: 'web', is_thread: false, message_id: 'mm1', session_id: 'main-1' });
  assert.equal(sendMain.sessionId, 'main-1');
  assert.equal(calls[1][1].session_id, 'main-1');
  // Missing write scope fails closed; only an explicit Main marker resolves primary.
  for (const req of [
    { op: 'send', text: 'unsafe' },
    { op: 'decide', text: 'unsafe' },
    { op: 'stop' },
  ]) {
    calls.length = 0;
    const result = await run(req, (name) => name === 'sessions.list'
      ? { sessions: [{ session_id: 'main-1', is_primary: true, is_thread: false }] }
      : {});
    assert.match(result.error, /needs sessionId.*explicit main:true/);
    assert.equal(calls.length, 0, `${req.op} without a target must not call the gateway`);
  }
  calls.length = 0;
  const stopSide = await run({ op: 'stop', sessionId: 's2' }, (name, params) => {
    assert.equal(params.session_id, 's2');
    return { cancelled: true };
  });
  assert.equal(stopSide.cancelled, true);
  assert.equal(calls[0][0], 'chat.cancel');
  calls.length = 0;
  const stopMain = await run({ op: 'stop', main: true }, (name, params) => name === 'sessions.list'
    ? { sessions: [{ session_id: 'main-1', is_primary: true, is_thread: false }] }
    : (assert.equal(params.session_id, 'main-1'), { cancelled: true }));
  assert.equal(stopMain.cancelled, true);
  // Create is CLOSED (issue #12 review): error before any gateway
  // call, so no chat.stream can land on Main unrecallably.
  calls.length = 0;
  const created = await run({ op: 'create', text: 'new chat please' }, () => ({}));
  assert.ok(created.error.includes('已关闭') && created.error.includes('Main'), created.error);
  assert.equal(calls.length, 0, 'create must not call the gateway at all');
  const createEmpty = await run({ op: 'create', text: '  ' }, () => ({}));
  assert.ok(createEmpty.error.includes('已关闭'), createEmpty.error);
  assert.equal(calls.length, 0);
  // Decide sends the option text via chat.stream.
  calls.length = 0;
  const decided = await run({ op: 'decide', text: 'Option B', sessionId: 's1' },
    () => ({ channel: 'web', is_thread: true, message_id: 'dm1', session_id: 's1' }));
  assert.equal(decided.messageId, 'dm1');
  assert.equal(calls[0][1].message, 'Option B');
  // Delete via session.delete, verified result.
  const del = await run({ op: 'delete', sessionId: 's2' },
    () => ({ deleted: true, root_agent_id: 'r1', session_id: 's2' }));
  assert.equal(del.deleted, true);
  const delBad = await run({ op: 'delete', sessionId: 's2' }, () => ({ deleted: false }));
  assert.ok(delBad.error.includes('未确认删除'), delBad.error);
  const bad = await run({ op: 'list' }, () => ({ unexpected: 1 }));
  assert.ok(bad.error.includes('shape unrecognised') && bad.error.includes('unexpected'), bad.error);
});

await test('muse api script: hung sendRequest times out, idempotent list retries, send does not', async () => {
  const code = readFileSync(new URL('../../page/muse/api.js', import.meta.url), 'utf8');
  let listCalls = 0; let streamCalls = 0;
  const win = {
    __hatchEarlyGatewayRuntimeState: {
      activeTargetKey: 'tk-1',
      activeRuntime: { getSnapshot: () => ({
        isConnected: false, connectionState: 'reconnecting',
        ensureLiveConnection: () => {},
        onEvent: () => {},
        sendRequest: (name) => {
          if (name === 'sessions.list') {
            listCalls += 1;
            // First call hangs forever (dead connection generation,
            // April 2026-12-25); the retry on a fresh snapshot works.
            return listCalls === 1 ? new Promise(() => {})
              : Promise.resolve({ sessions: [{ session_id: 'main-1', is_primary: true, is_thread: false }] });
          }
          streamCalls += 1;
          return new Promise(() => {});
        },
      }) },
    },
    __hatch_store__: { getState: () => ({ chat: {}, activity: {}, composer: {} }) },
  };
  const run = async (req) => {
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/' },
      localStorage: { getItem: () => null, setItem: () => {} },
      crypto: { randomUUID: () => 'hint-uuid-1' },
      setTimeout, clearTimeout,
    };
    return JSON.parse(await vm.runInNewContext(code.replace('{{=req}}', JSON.stringify(req)), sandbox));
  };
  const list = await run({ op: 'list', callTimeoutMs: 50 });
  assert.equal(list.sessions.length, 1, 'hung list retried and succeeded');
  assert.equal(listCalls, 2);
  const send = await run({ op: 'send', text: 'hi', sessionId: 'main-1', callTimeoutMs: 50 });
  assert.ok(send.error.includes('chat.stream timed out after 50ms'), send.error);
  assert.ok(send.error.includes('connectionState=reconnecting'), send.error);
  assert.equal(streamCalls, 1, 'write never retries (no double-send)');
  assert.equal(send.outcome, 'unknown', 'gateway-timed-out write is outcome=unknown (P0-5)');
});

await test('muse api script: idle-released runtime woken via INIT, retained, diag shapes', async () => {
  const code = readFileSync(new URL('../../page/muse/api.js', import.meta.url), 'utf8');
  const run = async (req, win) => {
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/' },
      document: { readyState: 'complete' },
      localStorage: { getItem: () => null, setItem: () => {} },
      crypto: { randomUUID: () => 'hint-uuid-1' },
      setTimeout, clearTimeout,
    };
    const out = await vm.runInNewContext(code.replace('{{=req}}', JSON.stringify(req)), sandbox);
    return JSON.parse(out);
  };
  const mkRuntime = (flags) => ({
    getSnapshot: () => ({
      isConnected: true, connectionState: 'connected',
      sendRequest: async () => ({ sessions: [{ session_id: 'main-1', title: 'Main chat', is_primary: true }] }),
      onEvent: () => {},
    }),
    prepare: async () => { flags.prepared = true; },
    retainForDocument: () => { flags.retained = true; },
  });
  // April v0.3.112: homepage complete, globals present, activeRuntime
  // null (idle-released), INIT a function. Calling INIT installs it.
  {
    const flags = {};
    const win = {
      __hatch_store__: { getState: () => ({}) },
      __hatchEarlyGatewayRuntimeState: { activeRuntime: null, activeTargetKey: 'tk-1', started: true },
      __HATCH_GATEWAY_INIT_AT__: 123,
    };
    win.__HATCH_GATEWAY_INIT__ = () => {
      flags.initCalled = (flags.initCalled || 0) + 1;
      win.__hatchEarlyGatewayRuntimeState.activeRuntime = mkRuntime(flags);
    };
    const list = await run({ op: 'list' }, win);
    assert.equal(list.sessions.length, 1, 'list succeeds after INIT wake');
    assert.equal(flags.initCalled, 1, 'INIT called once');
    assert.equal(flags.retained, true, 'runtime retained for document');
  }
  // INIT returning the runtime directly (promise) also counts.
  {
    const flags = {};
    const win = {
      __hatchEarlyGatewayRuntimeState: { activeRuntime: null, started: false },
      __HATCH_GATEWAY_INIT__: async () => mkRuntime(flags),
    };
    const list = await run({ op: 'list' }, win);
    assert.equal(list.sessions.length, 1, 'INIT() result runtime used');
  }
  // Nothing wakeable: error diag carries activeRuntime / INIT shapes.
  {
    const win = {
      __hatchEarlyGatewayRuntimeState: { activeRuntime: null, started: true },
      __HATCH_GATEWAY_INIT__: () => { throw new Error('nope'); },
    };
    const out = await run({ op: 'list', waitMs: 300 }, win);
    assert.ok(out.error.includes('gateway runtime not found'), out.error);
    assert.ok(out.error.includes('activeRuntime=null'), out.error);
    assert.ok(out.error.includes('INIT=function/0'), out.error);
    assert.ok(out.error.includes('started=true'), out.error);
    assert.ok(out.error.includes('wakeAttempts='), out.error);
  }
  // April 2026-12-25 14:42: INIT is a config object (token fields —
  // diag must show keys only), activeRuntime undefined on a
  // long-loaded page: fail fast with never-created marker for the
  // hub's reload self-heal, no wake-attempt burn.
  {
    const win = {
      __hatchEarlyGatewayRuntimeState: { activeRuntime: undefined, started: undefined },
      __HATCH_GATEWAY_INIT__: { version: 1, gatewayUrl: 'x', authToken: 'SECRET-VALUE' },
      dispatchEvent: () => true,
    };
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/' },
      document: { readyState: 'complete', visibilityState: 'hidden', dispatchEvent: () => true },
      localStorage: { getItem: () => null, setItem: () => {} },
      crypto: { randomUUID: () => 'hint-uuid-1' },
      performance: { now: () => 60000 },
      Event: class { constructor(type) { this.type = type; } },
      setTimeout, clearTimeout,
    };
    const t0 = Date.now();
    const out = JSON.parse(await vm.runInNewContext(
      code.replace('{{=req}}', JSON.stringify({ op: 'list' })), sandbox));
    assert.ok(out.error.includes('runtimeState=never-created'), out.error);
    assert.ok(out.error.includes('activeRuntime=undefined'), out.error);
    assert.ok(!out.error.includes('SECRET-VALUE'), 'INIT token value never logged');
    assert.ok(Date.now() - t0 < 2000, 'fails fast instead of burning budget');
  }
  // April 2026-12-25 21:31: pageAge 7 h hidden, wakeAttempts=247,
  // early-state key present in globals but value cleared (no
  // started= in diag) — old `!!g` gate missed it, so no marker, no
  // hub reload, every list burned 6 s on no-op wakes. Both cleared
  // shapes (null / undefined) must fail fast with the marker.
  for (const cleared of [null, undefined]) {
    const win = {
      __hatchEarlyGatewayRuntimeState: cleared,
      __HATCH_GATEWAY_INIT__: { version: 1, gatewayUrl: 'x', authToken: 'SECRET-VALUE' },
      __abMuseWake: { attempts: 247, at: 0, lastError: '' },
      dispatchEvent: () => true,
    };
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/' },
      document: { readyState: 'complete', visibilityState: 'hidden', dispatchEvent: () => true },
      localStorage: { getItem: () => null, setItem: () => {} },
      crypto: { randomUUID: () => 'hint-uuid-1' },
      performance: { now: () => 25408753 },
      Event: class { constructor(type) { this.type = type; } },
      setTimeout, clearTimeout,
    };
    const t0 = Date.now();
    const out = JSON.parse(await vm.runInNewContext(
      code.replace('{{=req}}', JSON.stringify({ op: 'list' })), sandbox));
    assert.ok(out.error.includes('runtimeState=never-created'), out.error);
    assert.ok(out.error.includes(`earlyState=${cleared === null ? 'null' : 'undefined'}`), out.error);
    assert.ok(!out.error.includes('SECRET-VALUE'), 'INIT token value never logged');
    assert.ok(Date.now() - t0 < 2000, 'cleared early-state fails fast for hub reload');
  }
  // Wakeable idle-release must NOT take the reload path: INIT is a
  // config object but state.start() installs the runtime.
  {
    const flags = {};
    const win = {
      __hatchEarlyGatewayRuntimeState: { activeRuntime: null, started: true },
      __HATCH_GATEWAY_INIT__: { version: 1, gatewayUrl: 'x' },
      dispatchEvent: () => true,
    };
    win.__hatchEarlyGatewayRuntimeState.start = () => {
      win.__hatchEarlyGatewayRuntimeState.activeRuntime = mkRuntime(flags);
    };
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/' },
      document: { readyState: 'complete', visibilityState: 'hidden', dispatchEvent: () => true },
      localStorage: { getItem: () => null, setItem: () => {} },
      crypto: { randomUUID: () => 'hint-uuid-1' },
      performance: { now: () => 25408753 },
      Event: class { constructor(type) { this.type = type; } },
      setTimeout, clearTimeout,
    };
    const out = JSON.parse(await vm.runInNewContext(
      code.replace('{{=req}}', JSON.stringify({ op: 'list' })), sandbox));
    assert.equal(out.sessions.length, 1, 'state.start wake used, no reload marker');
  }
  // Early-state cleared but cached runtime prepare() revives it:
  // wake must reach the cache even with g=null.
  {
    let prepared = false;
    const win = {
      __hatchEarlyGatewayRuntimeState: null,
      __HATCH_GATEWAY_INIT__: { version: 1, gatewayUrl: 'x' },
      dispatchEvent: () => true,
    };
    win.__abMuseRuntime = {
      getSnapshot: () => (prepared
        ? { isConnected: true, onEvent: () => {},
            sendRequest: async () => ({ sessions: [{ session_id: 'main-1', is_primary: true }] }) }
        : {}),
      prepare: async () => { prepared = true; },
      retainForDocument: () => {},
    };
    const sandbox = {
      window: win, location: { href: 'https://muse.ai/' },
      document: { readyState: 'complete', visibilityState: 'hidden', dispatchEvent: () => true },
      localStorage: { getItem: () => null, setItem: () => {} },
      crypto: { randomUUID: () => 'hint-uuid-1' },
      performance: { now: () => 25408753 },
      Event: class { constructor(type) { this.type = type; } },
      setTimeout, clearTimeout,
    };
    const out = JSON.parse(await vm.runInNewContext(
      code.replace('{{=req}}', JSON.stringify({ op: 'list' })), sandbox));
    assert.equal(prepared, true, 'cached runtime prepared despite g=null');
    assert.equal(out.sessions.length, 1, 'list succeeds via cached runtime wake');
  }
});

await test('observer keepalive: retain muse runtime, INIT-wake when released, stop clears', async () => {
  const timers = new FakeTimers();
  const { win, install, stop, keepalive } = makeObserverPage(timers);
  const flags = {};
  win.__hatchEarlyGatewayRuntimeState = {
    activeRuntime: {
      retainForDocument: () => { flags.retained = (flags.retained || 0) + 1; },
      isIdle: () => true,
      prepare: async () => { flags.prepared = (flags.prepared || 0) + 1; },
    },
  };
  install();
  assert.equal(flags.retained, 1, 'retained at install');
  assert.equal(flags.prepared, 1, 'idle runtime prepared');
  keepalive(); // SW-driven; in-page interval removed (timer throttling)
  assert.equal(flags.retained, 1, 'retain once per runtime instance');
  assert.equal(flags.prepared, 2, 'heartbeat prepares again while idle');
  // Background release: activeRuntime null -> INIT wake on heartbeat.
  win.__hatchEarlyGatewayRuntimeState.activeRuntime = null;
  win.__HATCH_GATEWAY_INIT__ = () => { flags.init = (flags.init || 0) + 1; };
  keepalive();
  assert.equal(flags.init, 1, 'INIT called when runtime released');
  // Early-state global cleared entirely (April 21:31, 7 h hidden):
  // keepalive falls back to the cached runtime instead of no-oping.
  win.__hatchEarlyGatewayRuntimeState = null;
  win.__HATCH_GATEWAY_INIT__ = { version: 1 };
  win.__abMuseRuntime = {
    retainForDocument: () => { flags.cachedRetained = (flags.cachedRetained || 0) + 1; },
    isIdle: () => true,
    prepare: async () => { flags.cachedPrepared = (flags.cachedPrepared || 0) + 1; },
  };
  keepalive();
  assert.equal(flags.cachedRetained, 1, 'cached runtime retained when early-state cleared');
  assert.equal(flags.cachedPrepared, 1, 'cached runtime prepared when early-state cleared');
  stop();
  keepalive();
  assert.equal(flags.init, 1, 'stop clears keepalive heartbeat');
});

await test('observer: gateway onEvent tap posts transcript/activity kinds', async () => {
  const timers = new FakeTimers();
  const { win, install, kinds, keepalive } = makeObserverPage(timers);
  const handlers = {};
  const snap = { onEvent: (name, fn) => { handlers[name] = fn; } };
  win.__hatchEarlyGatewayRuntimeState = {
    activeRuntime: { getSnapshot: () => snap, retainForDocument: () => {} },
  };
  install();
  assert.ok(handlers['delta.presentation'], 'delta tapped at install');
  assert.ok(handlers['message.assistant'], 'message tapped');
  handlers['message.assistant']({ session_id: 'other-session' });
  assert.deepEqual(kinds(), ['transcript'], 'new message in non-shown session still fires');
  keepalive(); // re-tap is a no-op per snapshot+generation
  assert.ok(snap.__abObserverTapped);
  // Final delta inside the 250ms throttle window must trailing-post,
  // not vanish (reply tail lost -> stale transcript).
  const before = kinds().length;
  handlers['delta.presentation']({ session_id: 's1' });
  handlers['delta.presentation']({ session_id: 's1' });
  await timers.advance(300);
  assert.ok(kinds().length > before, 'trailing transcript event delivered');
  // Startup reinjection replaces observer generation on the SAME
  // gateway snapshot: new generation must re-tap (boolean marker
  // used to kill the event chain for the page lifetime).
  const handlers2 = {};
  snap.onEvent = (name, fn) => { handlers2[name] = fn; };
  install('gen-2');
  assert.equal(typeof handlers2['delta.presentation'], 'function',
    'new observer generation re-taps surviving snapshot');
  handlers2['message.assistant']({ session_id: 's1' });
  await timers.advance(300);
  assert.ok(kinds().includes('transcript'), 're-tapped generation posts events');
});

await test('muse api script: completes with setTimeout fully throttled (background tab)', async () => {
  // April 2026-12-25 13:41: muse evals timed out at cap while hark
  // was fine; focusing the muse window fixed it. Intensive timer
  // throttling clamps hidden-page setTimeout to ~1/min, so api.js
  // waiting must not depend on it. Here setTimeout never fires.
  const code = readFileSync(new URL('../../page/muse/api.js', import.meta.url), 'utf8');
  let calls = 0;
  const win = {
    __hatchEarlyGatewayRuntimeState: { activeTargetKey: 'tk', activeRuntime: {
      getSnapshot: () => ({ isConnected: true, connectionState: 'connected',
        onEvent: () => {}, ensureLiveConnection: () => {},
        sendRequest: () => { calls += 1; return calls === 1
          ? new Promise(() => {})
          : Promise.resolve({ sessions: [{ session_id: 'm', is_primary: true }] }); } }),
      retainForDocument: () => {},
    } },
    __hatch_store__: { getState: () => ({}) },
  };
  const sandbox = { window: win, location: { href: 'https://muse.ai/' },
    document: { readyState: 'complete' },
    localStorage: { getItem: () => null, setItem: () => {} },
    crypto: { randomUUID: () => 'u' },
    setTimeout: () => 0, clearTimeout: () => {}, MessageChannel };
  const out = JSON.parse(await vm.runInNewContext(
    code.replace('{{=req}}', JSON.stringify({ op: 'list', callTimeoutMs: 60 })), sandbox));
  assert.equal(out.sessions.length, 1, 'hung call timed out + retried without timers');
  assert.equal(calls, 2);
});

await test('discarded claim tab: eval reload-wakes, payload reports sleep state', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 41, url: 'https://muse.ai/' }]);
  const logs = [];
  const tabs = new TabManager(adapter, { sendEvent: () => true, timers,
    logEvent: (level, tag, msg) => logs.push(msg) });
  await tabs.claim({ site: 'muse', tabId: 41 });
  const tab = await adapter.getTab(41);
  assert.equal(tab.autoDiscardable, false, 'claim sets autoDiscardable=false');
  assert.equal(tab.pinned, true, 'claim pins tab (Vivaldi ignores autoDiscardable)');
  // Browser hibernated it anyway (Vivaldi may ignore the flag).
  tab.discarded = true; tab.frozen = true;
  const payload = await tabs.tabsPayload();
  assert.equal(payload[0].discarded, true);
  assert.equal(payload[0].frozen, true);
  assert.equal(payload[0].autoDiscardable, false);
  let evalCalls = 0;
  const origExec = adapter.executeScript.bind(adapter);
  adapter.executeScript = async (id, expr) => {
    evalCalls += 1;
    if (evalCalls === 1) throw new Error('eval interrupted by navigation (target closed)');
    return origExec(id, expr);
  };
  let reloaded = false;
  const origReload = adapter.reloadTab.bind(adapter);
  adapter.reloadTab = async (id) => { reloaded = true; tab.discarded = false; await origReload(id); };
  const out = await tabs.eval({ site: 'muse', expression: 'x({"op":"list"})' }, {});
  assert.equal(reloaded, true, 'eval reload-wakes discarded tab first');
  assert.ok(out.value);
  assert.equal(evalCalls, 2, 'interrupted read-only eval after discarded-wake retried once');
  assert.ok(logs.some((m) => m.includes('已休眠')), logs.join(';'));
  const reloadLog = logs.filter((m) => m.startsWith('op=page_reload '));
  assert.equal(reloadLog.length, 2);
  assert.match(reloadLog[0], /reason=discarded result=start$/);
  assert.match(reloadLog[1], /reason=discarded result=issued ms=\d+$/);
});

await test('ensureSiteTabs: opens+claims missing muse/hark tabs, cooldown prevents loops', async () => {
  const adapter = new FakeAdapter([{ id: 51, url: 'https://hark.com/chat' }]);
  const tabs = new TabManager(adapter, { sendEvent: () => true });
  await tabs.ensureSiteTabs();
  const all = await adapter.listTabs();
  assert.ok(all.some((t) => t.url.startsWith('https://muse.ai')), 'muse tab opened');
  assert.equal(all.filter((t) => t.url.includes('hark.com')).length, 1, 'hark not duplicated');
  assert.ok(tabs.claimedTabId('muse') != null, 'muse claimed');
  // Close muse again: cooldown blocks immediate reopen loop.
  const museId = tabs.claimedTabId('muse');
  await adapter.removeTab(museId);
  await tabs.onTabRemoved(museId);
  await tabs.ensureSiteTabs();
  assert.ok(!(await adapter.listTabs()).some((t) => t.url.startsWith('https://muse.ai')), 'cooldown holds');
});

await test('debugger recovery: narrow trigger, CDP wake, reload, detach, cooldown, single-flight', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{
    id: 61, url: 'https://muse.ai/', discarded: true, frozen: true,
    active: false, lastAccessed: 123,
  }]);
  const logs = [];
  const tabs = new TabManager(adapter, {
    sendEvent: () => true, timers, now: () => timers.now,
    logEvent: (level, tag, msg) => logs.push(msg),
  });
  await tabs.claim({ site: 'muse', tabId: 61 });
  const tab = await adapter.getTab(61);
  tab.discarded = false;
  // Conventional success never attaches.
  await tabs.eval({ site: 'muse', expression: '1' }, {});
  assert.equal(adapter.dbg('attach').length, 0, 'normal eval does not attach');
  const params = (probeExpression, probeAfterReloadExpression = probeExpression) => ({
    site: 'muse', reason: 'eval_timeout_streak', triggerCount: 3,
    probeExpression, probeAfterReloadExpression,
  });
  // Narrow trigger: wrong site/reason never attaches.
  await assert.rejects(tabs.recoverRuntime({ ...params('probe-ok'), site: 'other' }, {}),
    (e) => e.code === 'invalid_params');
  await assert.rejects(tabs.recoverRuntime({ ...params('probe-ok'), reason: 'business_error' }, {}),
    (e) => e.code === 'invalid_params');
  assert.equal(adapter.dbg('attach').length, 0);
  // skipIfActive (0.4.42): the user is looking at the tab -> nothing attached, structured skip.
  tab.active = true;
  const sk = await tabs.recoverRuntime({ ...params('probe-ok'), skipIfActive: true }, {});
  assert.equal(sk.skipped, true, 'skipIfActive: skipped');
  assert.equal(sk.stage, 'tab_active');
  assert.equal(sk.error?.code, 'tab_active');
  assert.equal(adapter.dbg('attach').length, 0, 'skipIfActive: no attach');
  await assert.rejects(tabs.reload({ site: 'muse', skipIfActive: true }), (e) => e.code === 'tab_active');
  tab.active = false;
  tab.discarded = true;
  adapter.evalImpl = async (tabId, expression) => {
    if (expression === 'probe-ok') return JSON.stringify({ ok: true });
    if (expression === 'probe-bad') return JSON.stringify({ ok: false, error: 'gateway runtime not found' });
    return { tabId, expression };
  };
  let reloads = 0;
  const origReload = adapter.reloadTab.bind(adapter);
  adapter.reloadTab = async (id) => { reloads += 1; tab.discarded = false; await origReload(id); };

  // Probe succeeds after lifecycle/focus: no reload, prompt detach.
  let r = await tabs.recoverRuntime(params('probe-ok'), {});
  assert.equal(r.recovered, true);
  assert.equal(r.attach, 'attached');
  assert.equal(r.reload, false);
  assert.equal(r.detach, 'detached');
  assert.deepEqual(r.tab, { discarded: true, frozen: true, active: false, lastAccessed: 123 });
  assert.deepEqual(adapter.dbg('Page.setWebLifecycleState'), [{ state: 'active' }]);
  assert.deepEqual(adapter.dbg('Emulation.setFocusEmulationEnabled'),
    [{ enabled: true }, { enabled: false }], 'focus emulation cleaned up before detach');
  assert.ok(!adapter.dbgAttached.has(61), 'detached after recovery');
  assert.ok(logs.some((m) => m.includes('op=debugger_recovery')
    && m.includes('trigger_count=3') && m.includes('discarded=true')
    && m.includes('frozen=true') && m.includes('lastAccessed=123')), logs.join(';'));

  // Cooldown: immediate retry skips without attach.
  r = await tabs.recoverRuntime(params('probe-ok'), {});
  assert.equal(r.skipped, true);
  assert.equal(adapter.dbg('attach').length, 1, 'cooldown prevents attach storm');
  // A document-level navigation of the claimed tab resets that cooldown (2026-12-26: back-to-back hub
  // navigations left the second page never-created for up to a minute); an in-flight recovery is kept.
  assert.equal(tabs.debugger.resetRecoveryCooldown('muse'), true, 'navigation clears the cooldown');
  r = await tabs.recoverRuntime(params('probe-ok'), {});
  assert.equal(r.recovered, true, 'post-landing boot runs right after a navigation');
  assert.equal(adapter.dbg('attach').length, 2);
  r = await tabs.recoverRuntime(params('probe-ok'), {});
  assert.equal(r.skipped, true, 'cooldown re-armed after the recovery');

  // Unsupported CDP commands are recorded, recovery continues to
  // attached reload + second probe.
  await timers.advance(60_000);
  adapter.dbgErrors.set('Page.setWebLifecycleState', new Error("'Page.setWebLifecycleState' wasn't found"));
  adapter.dbgErrors.set('Emulation.setFocusEmulationEnabled', new Error('method not found'));
  r = await tabs.recoverRuntime(params('probe-bad', 'probe-ok'), {});
  assert.equal(r.recovered, true);
  assert.equal(r.reload, true);
  assert.equal(reloads, 1);
  assert.ok(r.commands.filter((c) => !c.ok).every((c) => c.unsupported),
    'unsupported commands recorded as unsupported, not success');
  assert.equal(r.detach, 'detached');
  adapter.dbgErrors.clear();

  // DevTools occupying the tab: clear debugger_busy, no reload loop.
  await timers.advance(60_000);
  adapter.dbgAttachError = new Error('Another debugger is already attached to the tab');
  r = await tabs.recoverRuntime(params('probe-ok'), {});
  assert.equal(r.recovered, false);
  assert.equal(r.error.code, 'debugger_busy');
  assert.match(r.error.message, /关闭 DevTools/);
  assert.equal(r.reload, false);
  adapter.dbgAttachError = null;

  // Failed recovery detaches and does not loop.
  await timers.advance(60_000);
  const attachesBefore = adapter.dbg('attach').length;
  r = await tabs.recoverRuntime(params('probe-bad'), {});
  assert.equal(r.recovered, false);
  assert.equal(r.reload, true);
  assert.equal(r.detach, 'detached');
  r = await tabs.recoverRuntime(params('probe-bad'), {});
  assert.equal(r.skipped, true);
  assert.equal(adapter.dbg('attach').length, attachesBefore + 1, 'no recovery loop');

  // Concurrent calls single-flight on one attach.
  await timers.advance(60_000);
  let releaseProbe;
  adapter.evalImpl = async () => {
    await new Promise((resolve) => { releaseProbe = resolve; });
    return JSON.stringify({ ok: true });
  };
  const attaches2 = adapter.dbg('attach').length;
  const p1 = tabs.recoverRuntime(params('probe-ok'), {});
  const p2 = tabs.recoverRuntime(params('probe-ok'), {});
  await flush();
  assert.equal(adapter.dbg('attach').length, attaches2 + 1, 'one attach for concurrent recovery');
  releaseProbe();
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.equal(r1.recovered, true);
  assert.equal(r2.recovered, true);
  assert.equal(r2.coalesced, true);
  assert.ok(!adapter.dbgAttached.has(61));
});


await test('recover_runtime keepAttachedMs: a recovered hidden tab stays attached (focus emulation on) until the window ends; permanent keep (0.4.46) survives tab activation and hub reconnects', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 61, url: 'https://muse.ai/', lastAccessed: 1 }]);
  const events = [];
  const tabs = new TabManager(adapter, { sendEvent: (e, p) => { events.push({ e, p }); return true; }, timers, now: () => timers.now });
  await tabs.claim({ site: 'muse', tabId: 61 });
  adapter.evalImpl = async (tabId, expression) => {
    if (expression === 'probe-ok') return JSON.stringify({ ok: true });
    if (expression === 'probe-bad') return JSON.stringify({ ok: false, error: 'gateway runtime not found' });
    return 'null';
  };
  const params = { site: 'muse', reason: 'runtime_never_created_after_reload', triggerCount: 1, probeExpression: 'probe-ok', probeAfterReloadExpression: 'probe-ok' };
  // Default: detach after recovery.
  let r = await tabs.recoverRuntime(params, {});
  assert.equal(r.detach, 'detached');
  await timers.advance(60_000);
  // keepAttachedMs: the session stays attached with focus emulation kept on (no cleanup command).
  r = await tabs.recoverRuntime({ ...params, keepAttachedMs: 12_000 }, {});
  assert.equal(r.recovered, true);
  assert.equal(r.detach, 'kept_attached');
  assert.equal(r.keepAttachedMs, 12_000);
  assert.ok(adapter.dbgAttached.has(61), 'still attached');
  // 0.4.45: after a reconnect the kept session is reported to the hub again (attach event replay).
  { const events = []; const orig = tabs.debugger.sendEvent; tabs.debugger.sendEvent = (t, p) => { events.push([t, p]); return true; };
    tabs.debugger.reportAttached('handshake_state'); tabs.debugger.sendEvent = orig;
    assert.deepEqual(events.filter((e) => e[0] === 'attach').map((e) => [e[1].site, e[1].attached, e[1].reason]), [['muse', true, 'handshake_state']]); }
  const focusCmds = adapter.dbg('Emulation.setFocusEmulationEnabled');
  assert.equal(focusCmds[focusCmds.length - 1].enabled, true, 'focus emulation left on while kept attached');
  await timers.advance(9_000);
  await flush();
  assert.ok(adapter.dbgAttached.has(61), 'past the 8 s idle policy, inside the keep window: still attached');
  await timers.advance(3_000);
  await flush();
  assert.ok(!adapter.dbgAttached.has(61), 'detached when the keep window expires');
  // 0.4.44: a keep request on an ALREADY kept session (hub restart -> ext_reconnect re-attach 10 s into a
  // 20 s window) reuses it and extends the window instead of leaving it to the 8 s idle timer.
  await timers.advance(60_000); // out of the previous recovery's cooldown
  r = await tabs.recoverRuntime({ ...params, keepAttachedMs: 20_000 }, {});
  assert.equal(r.attach, 'attached');
  await timers.advance(10_000); await flush();
  assert.ok(adapter.dbgAttached.has(61), 'inside the first keep window ' + JSON.stringify(r));
  r = await tabs.recoverRuntime({ ...params, reason: 'ext_reconnect', keepAttachedMs: 20_000, skipIfActive: true }, {});
  assert.equal(r.attach, 'reused', 'hub restart re-attach finds the kept session');
  assert.equal(r.detach, 'kept_attached', 'and extends it');
  await timers.advance(11_000); await flush(); // past the first window's end
  assert.ok(adapter.dbgAttached.has(61), 'extended window keeps the session attached past the first end');
  await timers.advance(10_000); await flush(); // past the extended end (10 s + 20 s)
  assert.ok(!adapter.dbgAttached.has(61), 'detached when the extended window expires');
  // 0.4.46: the user opening the tab no longer detaches (the hub asks for a permanent keep: the user
  // prefers the permanent automation bar over the layout jitter of attach/detach cycles).
  await timers.advance(60_000);
  r = await tabs.recoverRuntime({ ...params, keepAttachedMs: 600_000 }, {});
  assert.equal(r.detach, 'kept_attached');
  assert.ok(adapter.dbgAttached.has(61));
  await tabs.onTabActivated(61);
  await flush();
  assert.ok(adapter.dbgAttached.has(61), 'tab activated -> session stays (0.4.46)');
  await timers.advance(601_000); await flush();
  assert.ok(!adapter.dbgAttached.has(61), 'a window keep still ends at its window');
  // Permanent keep (hub sentinel KEEP_PERMANENT_MS): no window, no 30 min cap, user opening the tab is a no-op.
  await timers.advance(60_000);
  r = await tabs.recoverRuntime({ ...params, keepAttachedMs: KEEP_PERMANENT_MS }, {});
  assert.equal(r.detach, 'kept_attached');
  assert.equal(r.keepPermanent, true, 'result reports the permanent keep');
  assert.equal(r.keepAttachedMs, KEEP_PERMANENT_MS);
  await timers.advance(31 * 60_000); await flush();
  assert.ok(adapter.dbgAttached.has(61), 'permanent keep: still attached after 31 min (past the old cap)');
  await tabs.onTabActivated(61); await flush();
  assert.ok(adapter.dbgAttached.has(61), 'permanent keep: the user opening the tab does not detach');
  // Hub gone: a bounded grace (KEEP_HUB_GONE_MS) replaces the permanent keep — far longer than a hub
  // restart; the hub returning (handshake replay) restores it for good.
  tabs.hubDisconnected();
  await timers.advance(119_000); await flush();
  assert.ok(adapter.dbgAttached.has(61), 'hub gone < grace: still attached');
  tabs.debugger.reportAttached('handshake_state');
  await timers.advance(31 * 60_000); await flush();
  assert.ok(adapter.dbgAttached.has(61), 'hub back -> permanent keep restored');
  // Hub gone for good: the grace ends the session, no orphaned automation bar.
  tabs.hubDisconnected();
  await timers.advance(121_000); await flush();
  assert.ok(!adapter.dbgAttached.has(61), 'hub gone past the grace -> detached (keep_attached_expired)');
  // A failed recovery never keeps the attach.
  await timers.advance(60_000);
  adapter.dbgErrors.set('Page.setWebLifecycleState', new Error('nope'));
  r = await tabs.recoverRuntime({ ...params, probeExpression: 'probe-bad', probeAfterReloadExpression: 'probe-bad', keepAttachedMs: 600_000 }, {});
  assert.notEqual(r.detach, 'kept_attached');
  assert.ok(!adapter.dbgAttached.has(61));
  adapter.dbgErrors.clear();
});

await test('startup check: healthy no attach, unhealthy debugger-recovered, inject failure distinct, update forces', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([
    { id: 71, url: 'https://muse.ai/', discarded: false, frozen: false, active: false },
    { id: 72, url: 'https://hark.com/', discarded: false, frozen: false, active: false },
  ]);
  const logs = [];
  const tabs = new TabManager(adapter, {
    sendEvent: () => true, timers, now: () => timers.now,
    logEvent: (level, tag, msg) => logs.push(msg),
    startupHealthCheck: true,
  });
  let runtimeUp = true;
  let harkMode = 'ok'; // ok | auth | sleep
  adapter.evalImpl = async (tabId, expression) => {
    if (String(expression).includes('/api/conversations/status')) {
      if (harkMode === 'auth') return { ok: false, auth: true, status: 401 };
      if (harkMode === 'sleep') return { ok: false, error: 'fetch hung' };
      return { ok: true, status: 200 };
    }
    return runtimeUp;
  };
  await tabs.claim({ site: 'muse', tabId: 71 });
  await flush(); await flush();
  assert.equal(tabs.startupChecks.muse.result, 'ok', 'claim triggers immediate health check');
  assert.equal(adapter.dbg('attach').length, 0, 'healthy startup never attaches');
  assert.match(tabs.observerGeneration, /^\d+\.\d+\.\d+:/, 'generation carries ext version');
  assert.ok(logs.some((m) => m.includes('op=startup_check') && m.includes('result=ok')
    && m.includes('reason=claim')), logs.join(';'));
  // Ordinary re-claim same SW lifetime: no re-check storm.
  const checks = logs.filter((m) => m.includes('op=startup_check')).length;
  await tabs.claim({ site: 'muse', tabId: 71 });
  await flush();
  assert.equal(logs.filter((m) => m.includes('op=startup_check')).length, checks);
  // Update forces re-check; runtime down -> debugger wake, probe
  // after wake succeeds once runtime returns during attach.
  runtimeUp = false;
  const origAttach = adapter.debuggerAttach.bind(adapter);
  adapter.debuggerAttach = async (id) => { runtimeUp = true; return origAttach(id); };
  tabs.noteInstalled('update');
  await tabs.startupCheckAll('update');
  await flush(); await flush();
  assert.equal(tabs.startupChecks.muse.result, 'recovered');
  assert.equal(tabs.startupChecks.muse.reason, 'update');
  assert.equal(adapter.dbg('attach').length, 1, 'only unhealthy startup attaches');
  assert.ok(!adapter.dbgAttached.has(71), 'detached after startup recovery');
  // Hark startup: real ping, never ping=unknown ok.
  tabs.claims.set('hark', 72);
  const harkOk = await tabs.startupCheck('hark', 'claim');
  assert.equal(harkOk.result, 'ok');
  assert.equal(harkOk.ping, 'ok', 'hark health proven by status ping');
  assert.ok(logs.some((m) => m.includes('op=startup_check site=hark')
    && m.includes('ping=ok') && m.includes('active=false')), logs.join(';'));
  assert.equal(adapter.dbg('attach').length, 1, 'healthy hark does not attach');
  // Auth failure: distinct, no debugger/reload loop.
  harkMode = 'auth';
  const harkAuth = await tabs.startupCheck('hark', 'update');
  assert.equal(harkAuth.result, 'auth_failed');
  assert.equal(harkAuth.ping, 'auth');
  assert.equal(adapter.dbg('attach').length, 1, 'auth failure does not attach');
  // Sleeping hark (ping fails): debugger lifecycle/focus recovery,
  // ping succeeds once attach wakes it; no focus steal, detach.
  harkMode = 'sleep';
  const origAttach2 = adapter.debuggerAttach.bind(adapter);
  adapter.debuggerAttach = async (id) => { if (id === 72) harkMode = 'ok'; return origAttach2(id); };
  const harkRec = await tabs.startupCheck('hark', 'update');
  assert.equal(harkRec.result, 'recovered');
  assert.equal(harkRec.ping, 'ok');
  assert.ok(!adapter.dbgAttached.has(72), 'hark recovery detaches');
  // Injection failure + ping failure enters recovery too; still
  // distinguishable when recovery cannot fix injection.
  adapter.injectObserver = async () => { throw new Error('cannot inject'); };
  harkMode = 'sleep';
  adapter.debuggerAttach = origAttach2;
  const hark2 = await tabs.startupCheck('hark', 'update');
  assert.equal(hark2.result, 'inject_failed');
  const status = await tabs.status();
  assert.equal(status.startupChecks.hark.result, 'inject_failed');
  assert.equal(status.observerGeneration, tabs.observerGeneration);
});

await test('eval before claim waits briefly and self-heals; diag carries op/queue/tab state', async () => {
  const timers = new FakeTimers();
  const adapter = new FakeAdapter([{ id: 81, url: 'https://muse.ai/', discarded: false, frozen: true, active: false, lastAccessed: 456 }]);
  const tabs = new TabManager(adapter, {
    sendEvent: () => true, timers, now: () => timers.now, startupHealthCheck: true,
  });
  adapter.evalImpl = async () => JSON.stringify({ ok: true });
  const ctx = { diag: {} };
  const pending = tabs.handlers().eval({ site: 'muse', expression: 'x({"op":"history","text":"secret-body"})' }, ctx);
  await flush();
  await tabs.claim({ site: 'muse', tabId: 81 });
  const out = await pending;
  assert.ok(out.value, 'eval waited for claim instead of not_claimed');
  assert.equal(ctx.diag.claimWaited, true);
  assert.equal(ctx.diag.evalOp, 'history', 'safe op label only, no body');
  assert.equal(ctx.diag.frozen, true);
  assert.equal(ctx.diag.active, false);
  assert.equal(ctx.diag.lastAccessed, 456);
  assert.equal(typeof ctx.diag.queueWaitMs, 'number');
});


await test('P0-5 abandoned: stale navigate/eval never land, write eval never auto-retries', async () => {
  assert.equal(isReadOnlyEval('x({"op":"history"})'), true);
  assert.equal(isReadOnlyEval('x({"op":"send","text":"hi"})'), false);
  assert.equal(isReadOnlyEval('document.readyState'), true);
  assert.equal(isReadOnlyEval('someSideEffect()'), false, 'unknown expression assumed side-effecting');

  // Navigate abandoned while SPA landing is being polled: throws,
  // and crucially does NOT fall through to a full navigation.
  {
    const timers = new FakeTimers();
    const adapter = new FakeAdapter([{ id: 91, url: 'https://muse.ai/thread/aaa', active: true }]);
    adapter.timers = timers;
    const tabs = new TabManager(adapter, { sendEvent: () => true, timers, now: () => timers.now });
    await tabs.claim({ site: 'muse', tabId: 91 });
    adapter.updateCalls.length = 0;
    adapter.evalImpl = async () => 'https://muse.ai/thread/bbb'; // anchor clicked, route never lands
    const ctx = { abandoned: false, diag: {} };
    const pending = tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/bbb' }, ctx);
    const rejected = assert.rejects(pending, (e) => e.code === 'timeout' && /abandoned/.test(e.message));
    await flush();
    ctx.abandoned = true;
    await timers.advance(500);
    await rejected;
    assert.ok(!adapter.updateCalls.some(([, props]) => props.url),
      'abandoned navigate never full-navigates');
    assert.equal(adapter.tabs.get(91).url, 'https://muse.ai/thread/aaa');
  }

  // Navigate already abandoned at entry: no script, no navigation.
  {
    const adapter = new FakeAdapter([{ id: 92, url: 'https://muse.ai/', active: true }]);
    const tabs = new TabManager(adapter, { sendEvent: () => true });
    await tabs.claim({ site: 'muse', tabId: 92 });
    adapter.evalCalls.length = 0;
    adapter.updateCalls.length = 0;
    await assert.rejects(
      tabs.navigate({ site: 'muse', url: 'https://muse.ai/thread/bbb' }, { abandoned: true, diag: {} }),
      (e) => e.code === 'timeout');
    assert.equal(adapter.evalCalls.length, 0);
    assert.ok(!adapter.updateCalls.some(([, props]) => props.url));
  }

  // Eval abandoned during the discarded-wake reload: the (write)
  // expression never starts.
  {
    const adapter = new FakeAdapter([{ id: 93, url: 'https://muse.ai/', discarded: true }]);
    const tabs = new TabManager(adapter, { sendEvent: () => true });
    await tabs.claim({ site: 'muse', tabId: 93 });
    const ctx = { abandoned: false, diag: {} };
    const origReload = adapter.reloadTab.bind(adapter);
    adapter.reloadTab = async (id) => { ctx.abandoned = true; adapter.tabs.get(id).discarded = false; await origReload(id); };
    adapter.evalCalls.length = 0;
    await assert.rejects(
      tabs.eval({ site: 'muse', expression: 'x({"op":"send","text":"hi"})' }, ctx),
      (e) => e.code === 'timeout' && /abandoned/.test(e.message));
    assert.equal(adapter.evalCalls.length, 0, 'abandoned write eval never executed');
  }

  // Discarded-wake interrupted WRITE eval: no auto-retry (it may
  // already have landed); interrupted READ eval still retries once.
  {
    const adapter = new FakeAdapter([{ id: 94, url: 'https://muse.ai/', discarded: true }]);
    const tabs = new TabManager(adapter, { sendEvent: () => true });
    await tabs.claim({ site: 'muse', tabId: 94 });
    let calls = 0;
    adapter.evalImpl = async () => {
      calls += 1;
      if (calls === 1) throw new Error('eval interrupted by navigation (target closed)');
      return 'ok';
    };
    const origReload = adapter.reloadTab.bind(adapter);
    adapter.reloadTab = async (id) => { adapter.tabs.get(id).discarded = false; await origReload(id); };
    await assert.rejects(
      tabs.eval({ site: 'muse', expression: 'x({"op":"send","text":"hi"})' }, { diag: {} }),
      /interrupted by navigation/);
    assert.equal(calls, 1, 'side-effecting expression never auto-retried');
    // Read op on a freshly discarded tab: retry still works.
    adapter.tabs.get(94).discarded = true;
    calls = 0;
    const out = await tabs.eval({ site: 'muse', expression: 'x({"op":"history"})' }, { diag: {} });
    assert.equal(out.value, 'ok');
    assert.equal(calls, 2, 'read-only expression retried once after discarded wake');
  }

  // Queued behind a hung eval, abandoned while waiting: never runs.
  {
    const adapter = new FakeAdapter([{ id: 95, url: 'https://muse.ai/', active: true }]);
    const tabs = new TabManager(adapter, { sendEvent: () => true });
    await tabs.claim({ site: 'muse', tabId: 95 });
    let release;
    adapter.evalImpl = async (tabId, expression) => {
      if (expression === 'hang') return new Promise((r) => { release = () => r('done'); });
      return 'ok';
    };
    const handlers = tabs.handlers();
    const first = handlers.eval({ site: 'muse', expression: 'hang' }, { diag: {} });
    await flush();
    const ctx = { abandoned: false, diag: {} };
    const second = handlers.navigate({ site: 'muse', url: 'https://muse.ai/thread/bbb' }, ctx);
    const rejected = assert.rejects(second, (e) => e.code === 'timeout' && /abandoned/.test(e.message));
    await flush();
    ctx.abandoned = true;
    adapter.updateCalls.length = 0;
    release();
    await first;
    await rejected;
    assert.ok(!adapter.updateCalls.some(([, props]) => props.url),
      'queued-then-abandoned navigate never lands');
  }
});

console.log(`mock-hub: ${passed} test groups passed`);
