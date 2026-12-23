// Hub WebSocket client (protocol §1/§2/§7). Transport-agnostic: the socket
// factory, timers and clock are injected so extension/test/mock-hub.mjs can
// drive the exact same code under node with a fake socket pair.

import {
  EXT_VERSION,
  MAX_INBOUND_BYTES,
  MAX_OUTBOUND_BYTES,
  METHOD_TIMEOUTS_MS,
  PROTO_VERSION,
  STAGE3_METHODS,
  ExtError,
  backoffMs,
  byteLength,
  truncateMessage,
  validBrowserId,
} from './protocol.js';

const HANDSHAKE_TIMEOUT_MS = 5_000;
// unauthorized / proto_mismatch / duplicate_browser: stop fast retry and
// fall back to the alarms cadence (protocol §2.5).
const SLOW_RETRY_MS = 60_000;
const SLOW_RETRY_CODES = new Set(['unauthorized', 'proto_mismatch', 'duplicate_browser']);

export class HubConnection {
  // opts:
  //   getConfig: async () => ({ hubUrl, token, browserId } | null)
  //   createSocket: (url) => WebSocket-like { send, close, onopen, onmessage, onclose, onerror }
  //   handlers: { method: async (params) => result }
  //   onConnected: (welcome) => void   // after hello succeeds
  //   onState: (state) => void         // options-page status
  //   log: (msg) => void
  //   timers: { setTimeout, clearTimeout } (injectable for tests)
  //   random: () => [0,1)
  constructor(opts) {
    this.getConfig = opts.getConfig;
    this.createSocket = opts.createSocket;
    this.handlers = opts.handlers || {};
    this.onConnected = opts.onConnected || (() => {});
    this.onState = opts.onState || (() => {});
    this.log = opts.log || (() => {});
    this.timers = opts.timers || { setTimeout, clearTimeout };
    this.random = opts.random || Math.random;

    this.state = 'idle'; // idle|connecting|handshaking|connected|waiting|unauthorized|superseded|unpaired
    this.detail = '';
    this.welcome = null;
    this.socket = null;
    this.attempt = 0;
    this.reconnectTimer = null;
    this.handshakeTimer = null;
    this.watchdogTimer = null;
    this.pingIntervalMs = 20_000;
    this.stopped = false;
    this.generation = 0; // invalidates callbacks from replaced sockets
  }

  status() {
    return { state: this.state, detail: this.detail, welcome: this.welcome };
  }

  setState(state, detail = '') {
    this.state = state;
    this.detail = detail;
    this.onState(this.status());
  }

  // Idempotent: safe to call from SW start, alarms, options changes.
  async ensureConnected() {
    if (this.stopped) return;
    if (this.state === 'connecting' || this.state === 'handshaking' || this.state === 'connected') return;
    if (this.state === 'superseded') return; // another connection owns this browserId
    if (this.connecting) return this.connecting;
    this.clearTimer('reconnectTimer');
    this.connecting = this.connect().finally(() => { this.connecting = null; });
    await this.connecting;
  }

  // Config changed (options page): drop everything and reconnect fresh.
  async restart() {
    this.generation += 1;
    this.attempt = 0;
    this.slowRetry = false;
    this.clearTimer('reconnectTimer');
    this.clearTimer('handshakeTimer');
    this.clearTimer('watchdogTimer');
    const socket = this.socket;
    this.socket = null;
    this.welcome = null;
    if (socket) {
      try { socket.close(1000, 'config changed'); } catch { /* already gone */ }
    }
    this.setState('idle');
    await this.ensureConnected();
  }

  stop() {
    this.stopped = true;
    this.generation += 1;
    this.clearTimer('reconnectTimer');
    this.clearTimer('handshakeTimer');
    this.clearTimer('watchdogTimer');
    if (this.socket) {
      try { this.socket.close(1000, 'stopped'); } catch { /* ignore */ }
      this.socket = null;
    }
    this.setState('idle');
  }

  async connect() {
    const config = await this.getConfig();
    if (this.stopped) return;
    if (!config || !config.token || !validBrowserId(config.browserId)) {
      this.setState('unpaired', '尚未配对：在选项页粘贴 hub 控制台生成的配对链接');
      return;
    }
    const gen = ++this.generation;
    this.setState('connecting', config.hubUrl);
    let socket;
    try {
      socket = this.createSocket(config.hubUrl);
    } catch (e) {
      this.scheduleReconnect(`无法创建连接：${truncateMessage(e.message)}`);
      return;
    }
    this.socket = socket;

    socket.onopen = () => {
      if (gen !== this.generation) return;
      this.setState('handshaking');
      this.sendRaw({
        id: 'x-0',
        method: 'hello',
        params: {
          browserId: config.browserId,
          extVersion: EXT_VERSION,
          protoVersion: PROTO_VERSION,
          token: config.token,
        },
      });
      this.handshakeTimer = this.timers.setTimeout(() => {
        if (gen !== this.generation) return;
        this.log('hello 超时，断开重连');
        try { socket.close(1000, 'handshake timeout'); } catch { /* ignore */ }
      }, HANDSHAKE_TIMEOUT_MS);
    };

    socket.onmessage = (event) => {
      if (gen !== this.generation) return;
      const text = typeof event.data === 'string' ? event.data : String(event.data ?? '');
      this.onFrame(text, gen);
    };

    socket.onerror = () => {
      // onclose follows; nothing to do here.
    };

    socket.onclose = (event) => {
      if (gen !== this.generation) return;
      this.socket = null;
      this.welcome = null;
      this.clearTimer('handshakeTimer');
      this.clearTimer('watchdogTimer');
      if (this.stopped) return;
      if (event && event.code === 4001) {
        // Same browserId + same token reconnected elsewhere (protocol §2.6):
        // the newer connection owns the claim; do not fight it.
        this.setState('superseded', '已被同一浏览器的新连接取代');
        return;
      }
      if (this.slowRetry) {
        const detail = this.detail;
        this.setState(this.slowState || 'waiting', detail);
        this.scheduleReconnect(detail, SLOW_RETRY_MS);
        return;
      }
      this.scheduleReconnect('与 hub 的连接已断开');
    };
  }

  scheduleReconnect(detail, delayMs) {
    if (this.stopped) return;
    const delay = delayMs ?? backoffMs(this.attempt, this.random);
    this.attempt += 1;
    if (this.state !== 'unauthorized') this.setState('waiting', detail);
    this.clearTimer('reconnectTimer');
    this.reconnectTimer = this.timers.setTimeout(() => {
      this.reconnectTimer = null;
      if (this.state === 'waiting' || this.state === 'unauthorized') this.setState('idle');
      this.ensureConnected();
    }, delay);
  }

  clearTimer(name) {
    if (this[name] != null) {
      this.timers.clearTimeout(this[name]);
      this[name] = null;
    }
  }

  sendRaw(frame) {
    if (!this.socket) return false;
    const text = JSON.stringify(frame);
    if (byteLength(text) > MAX_OUTBOUND_BYTES) {
      if (frame.id && frame.ok !== undefined) {
        // Replace an oversized response with a small too_large error.
        return this.sendRaw({
          id: frame.id,
          ok: false,
          error: { code: 'too_large', message: 'response exceeds 16 MiB frame cap' },
        });
      }
      this.log(`丢弃超限事件帧 ${frame.event || ''}`);
      return false;
    }
    try {
      this.socket.send(text);
      return true;
    } catch {
      return false;
    }
  }

  sendEvent(event, params) {
    if (this.state !== 'connected') return false;
    return this.sendRaw({ event, params });
  }

  armWatchdog(gen) {
    this.clearTimer('watchdogTimer');
    this.watchdogTimer = this.timers.setTimeout(() => {
      if (gen !== this.generation) return;
      this.log('3×pingInterval 未收到 ping，主动断开重连');
      if (this.socket) {
        try { this.socket.close(1000, 'ping timeout'); } catch { /* ignore */ }
      }
    }, this.pingIntervalMs * 3);
  }

  onFrame(text, gen) {
    if (byteLength(text) > MAX_INBOUND_BYTES) {
      // Oversized hub -> extension frame: answer too_large if it looks like a
      // request, never disconnect (protocol §1).
      let id = null;
      try { id = JSON.parse(text).id; } catch { /* unparseable */ }
      if (typeof id === 'string') {
        this.sendRaw({ id, ok: false, error: { code: 'too_large', message: 'frame exceeds 1 MiB cap' } });
      } else {
        this.log('丢弃超限帧');
      }
      return;
    }
    let frame;
    try {
      frame = JSON.parse(text);
    } catch {
      this.log('丢弃非 JSON 帧');
      return;
    }
    if (!frame || typeof frame !== 'object') return;

    // Response to our hello (the only extension-initiated request).
    if (frame.id === 'x-0' && frame.ok !== undefined) {
      this.onHelloResponse(frame, gen);
      return;
    }
    if (typeof frame.event === 'string') {
      if (frame.event === 'ping') {
        this.sendRaw({ event: 'pong', params: {} });
        if (this.state === 'connected') this.armWatchdog(gen);
      } else {
        this.log(`忽略未知 hub 事件 ${frame.event}`);
      }
      return;
    }
    if (typeof frame.method === 'string' && typeof frame.id === 'string') {
      if (this.state !== 'connected') {
        this.sendRaw({
          id: frame.id,
          ok: false,
          error: { code: 'internal', message: 'handshake not complete' },
        });
        return;
      }
      this.dispatch(frame);
    }
  }

  onHelloResponse(frame, gen) {
    this.clearTimer('handshakeTimer');
    if (frame.ok) {
      this.welcome = frame.result || {};
      this.pingIntervalMs = this.welcome.pingIntervalMs || 20_000;
      this.attempt = 0;
      this.slowRetry = false;
      this.setState('connected', this.welcome.hubVersion ? `hub ${this.welcome.hubVersion}` : '');
      this.armWatchdog(gen);
      this.onConnected(this.welcome);
      return;
    }
    const code = frame.error?.code || 'internal';
    const message = truncateMessage(frame.error?.message || code);
    this.log(`hello 被拒绝：${code} ${message}`);
    if (SLOW_RETRY_CODES.has(code)) {
      this.slowRetry = true;
      this.slowState = code === 'unauthorized' ? 'unauthorized' : 'waiting';
      this.setState(this.slowState, code === 'unauthorized' ? '令牌无效，请重新配对' : message);
    }
    // Hub disconnects after a refused hello; onclose schedules the retry.
    // If it does not, close ourselves so the retry path still runs.
    if (this.socket) {
      try { this.socket.close(1000, 'hello refused'); } catch { /* ignore */ }
    }
  }

  async dispatch(frame) {
    const { id, method } = frame;
    const params = frame.params && typeof frame.params === 'object' ? frame.params : {};
    const handler = this.handlers[method];
    if (!handler) {
      const stage3 = STAGE3_METHODS.includes(method);
      this.sendRaw({
        id,
        ok: false,
        error: {
          code: 'unknown_method',
          message: stage3
            ? `${method} not implemented in extension ${EXT_VERSION} (stage 3)`
            : `unknown method: ${method}`,
        },
      });
      return;
    }
    const timeoutMs = METHOD_TIMEOUTS_MS[method] ?? 30_000;
    let timer = null;
    try {
      const result = await Promise.race([
        Promise.resolve().then(() => handler(params)),
        new Promise((_, reject) => {
          timer = this.timers.setTimeout(() => {
            reject(new ExtError('timeout', `timed out after ${timeoutMs} ms waiting for page`));
          }, timeoutMs);
        }),
      ]);
      this.sendRaw({ id, ok: true, result: result ?? {} });
    } catch (e) {
      const code = e instanceof ExtError ? e.code : 'internal';
      this.sendRaw({
        id,
        ok: false,
        error: { code, message: truncateMessage(e?.message || String(e)) },
      });
    } finally {
      if (timer != null) this.timers.clearTimeout(timer);
    }
  }
}
