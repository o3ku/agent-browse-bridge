// Hub WebSocket client (protocol §1/§2/§7). Transport-agnostic: the socket
// factory, timers and clock are injected so extension/test/mock-hub.mjs can
// drive the exact same code under node with a fake socket pair.

import {
  EXT_VERSION,
  MAX_INBOUND_BYTES,
  MAX_OUTBOUND_BYTES,
  METHOD_TIMEOUTS_MS,
  PROTO_VERSION,
  ExtError,
  backoffMs,
  byteLength,
  hostOfHubUrl,
  truncateMessage,
  validBrowserId,
} from './protocol.js';

const HANDSHAKE_TIMEOUT_MS = 5_000;
// proto_mismatch / duplicate_browser: stop fast retry and fall back to the
// alarms cadence (protocol §2.5). unauthorized instead clears the token and
// returns to the pairing flow (§2.1).
const SLOW_RETRY_MS = 60_000;
const SLOW_RETRY_CODES = new Set(['proto_mismatch', 'duplicate_browser']);
// Pairing refused/expired/rate-limited: do not spam the hub console with a new
// pending card right away; explicit rejection waits longest (protocol §2.1).
const PAIR_REJECTED_RETRY_MS = 5 * 60_000;
const PAIR_RETRY_MS = 60_000;
// A superseded connection stays silent so it does not fight its replacement,
// but if that replacement later vanishes, alarms may retry after this long.
const SUPERSEDED_RETRY_MS = 5 * 60_000;

export class HubConnection {
  // opts:
  //   getConfig: async () => ({ hubUrl, token?, browserId?, pairedHost?, browserKind?, paused? })
  //   savePairing: async ({ token, browserId, hubUrl, pairedHost }) => void  // pair_result landed
  //   clearPairing: async () => void  // token revoked/invalid/address changed: back to pairing
  //   onDisconnected: () => void      // socket dropped: abort page-side upload assemblies
  //   createSocket: (url) => WebSocket-like { send, close, onopen, onmessage, onclose, onerror }
  //   handlers: { method: async (params) => result }
  //   onConnected: (welcome) => void   // after hello succeeds
  //   onState: (state) => void         // options-page status
  //   log: (msg) => void
  //   timers: { setTimeout, clearTimeout } (injectable for tests)
  //   random: () => [0,1)
  //   now: () => ms epoch (injectable for tests)
  constructor(opts) {
    this.getConfig = opts.getConfig;
    this.savePairing = opts.savePairing || (async () => {});
    this.savePairRequestId = opts.savePairRequestId || (async () => {});
    this.clearPairing = opts.clearPairing || (async () => {});
    this.randomId = opts.randomId || (() => globalThis.crypto?.randomUUID?.() || `r-${Math.random().toString(36).slice(2)}-${Date.now().toString(36)}`);
    this.createSocket = opts.createSocket;
    this.handlers = opts.handlers || {};
    this.onConnected = opts.onConnected || (() => {});
    this.onDisconnected = opts.onDisconnected || (() => {});
    this.onState = opts.onState || (() => {});
    this.log = opts.log || (() => {});
    this.timers = opts.timers || { setTimeout: (...a) => globalThis.setTimeout(...a), clearTimeout: (id) => globalThis.clearTimeout(id) };
    this.random = opts.random || Math.random;
    this.now = opts.now || Date.now;
    this.supersededAt = null;

    this.state = 'idle'; // idle|connecting|handshaking|pairing|connected|waiting|superseded|unpaired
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
    if (this.state === 'connecting' || this.state === 'handshaking' || this.state === 'pairing' || this.state === 'connected') return;
    if (this.state === 'superseded') {
      // Another connection owns this browserId; only retry once it has had
      // ample time to disappear (alarms wake us every minute).
      if (this.supersededAt == null || this.now() - this.supersededAt < SUPERSEDED_RETRY_MS) return;
      this.supersededAt = null;
      this.setState('idle');
    }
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
    this.pairRetryMs = null;
    this.reconnectNow = false;
    this.supersededAt = null;
    this.clearTimer('reconnectTimer');
    this.clearTimer('handshakeTimer');
    this.clearTimer('watchdogTimer');
    const socket = this.socket;
    this.socket = null;
    this.welcome = null;
    if (socket) {
      try { socket.close(1000, 'config changed'); } catch { /* already gone */ }
      try { this.onDisconnected(); } catch { /* cleanup only */ }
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
    if (!config || config.paused) {
      this.setState('unpaired', '已断开配对：在选项页点「重新配对」');
      return;
    }
    // Paired (stored token + hub-assigned browserId + pairedHost matching the
    // current address) -> hello; otherwise the auto-pair flow: pair_request
    // and wait for the console to confirm (§2.1). A token is only valid for
    // the host:port it was paired with (§10): changing the hub address means
    // disconnecting from the old hub, clearing the old pairing and asking the
    // new address afresh — never hello-ing the old token to a new host. A
    // token without a usable browserId (old link flow) or without pairedHost
    // (paired before this binding existed) is likewise dropped and re-paired.
    const host = hostOfHubUrl(config.hubUrl);
    this.currentHubUrl = config.hubUrl;
    this.pairing = !(config.token && validBrowserId(config.browserId)
      && config.pairedHost && host && config.pairedHost === host);
    if (this.pairing && config.token) {
      if (config.pairedHost && host && config.pairedHost !== host) {
        this.log(`hub 地址已变更（${config.pairedHost} -> ${host}），清除旧配对后向新地址重新配对`);
      }
      await this.clearPairing();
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
      if (this.pairing) {
        // Persisted across SW recycles/reconnects: the hub rebinds the same
        // pending card instead of replacing it under the console.
        this.pairRequestId = config.pairRequestId || this.randomId();
        if (!config.pairRequestId) this.savePairRequestId(this.pairRequestId).catch(() => {});
        this.sendRaw({
          id: 'x-0',
          method: 'pair_request',
          params: {
            browserKind: config.browserKind || 'unknown',
            extVersion: EXT_VERSION,
            protoVersion: PROTO_VERSION,
            requestId: this.pairRequestId,
          },
        });
      } else {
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
      }
      this.handshakeTimer = this.timers.setTimeout(() => {
        if (gen !== this.generation) return;
        this.log('握手超时，断开重连');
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
      // Page-side upload assemblies cannot outlive the connection that was
      // feeding them (§4): abort locally instead of leaving up to 64 MiB in
      // the page until expiry/navigation.
      try { this.onDisconnected(); } catch { /* cleanup only */ }
      if (this.stopped) return;
      if (event && event.code === 4001) {
        // Same browserId + same token reconnected elsewhere (protocol §2.6):
        // the newer connection owns the claim; do not fight it.
        this.supersededAt = this.now();
        this.setState('superseded', '已被同一浏览器的新连接取代');
        return;
      }
      if (this.reconnectNow) {
        // pair_result saved (or token cleared after revoke): reconnect at once
        // so the hello / fresh pair_request goes out without a backoff wait.
        // The hub closes right after pair_result, possibly before the storage
        // write lands: wait for it, or getConfig would re-read the old state.
        this.reconnectNow = false;
        this.attempt = 0;
        const write = this.pairingWrite;
        this.pairingWrite = null;
        const go = () => { if (!this.stopped) { this.setState('idle'); this.ensureConnected(); } };
        if (write) write.catch(() => {}).finally(go);
        else go();
        return;
      }
      if (event && event.code === 4003 && !this.pairing) {
        // Token revoked while connected: drop it and fall back to pairing.
        this.log('令牌已被 hub 吊销，清除后重新配对');
        this.clearPairing().catch(() => {}).finally(() => {
          if (this.stopped) return;
          this.attempt = 0;
          this.setState('idle');
          this.ensureConnected();
        });
        return;
      }
      if (this.pairing && event && (event.code === 4006 || event.code === 4007) && !this.pairRetryMs) {
        // Pairing decision close whose pair_result/pair_rejected event we
        // never saw (lost frame): do not fast-reconnect and spam a new card;
        // back off like an expired request (§2.1).
        this.pairRetryMs = PAIR_RETRY_MS;
        this.detail = '配对结果未收到，稍后自动重新请求';
      }
      if (this.pairRetryMs) {
        const detail = this.detail;
        const delay = this.pairRetryMs;
        this.pairRetryMs = null;
        this.setState('waiting', detail);
        this.scheduleReconnect(detail, delay);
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
    this.setState('waiting', detail);
    this.clearTimer('reconnectTimer');
    this.reconnectTimer = this.timers.setTimeout(() => {
      this.reconnectTimer = null;
      if (this.state === 'waiting') this.setState('idle');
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

    // Response to our hello / pair_request (the only extension-initiated requests).
    if (frame.id === 'x-0' && frame.ok !== undefined) {
      if (this.pairing) this.onPairResponse(frame, gen);
      else this.onHelloResponse(frame, gen);
      return;
    }
    if (typeof frame.event === 'string') {
      if (frame.event === 'pair_result' || frame.event === 'pair_rejected') {
        this.onPairEvent(frame, gen);
        return;
      }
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
        // Hub must not send requests before welcome (§2); answering would
        // itself be a protocol violation, so log and drop.
        this.log(`握手未完成，丢弃 hub 请求 ${frame.method}`);
        return;
      }
      this.dispatch(frame);
    }
  }

  onHelloResponse(frame, gen) {
    this.clearTimer('handshakeTimer');
    if (frame.ok) {
      this.welcome = frame.result || {};
      const negotiated = this.welcome.protoVersion;
      if (typeof negotiated === 'number' && (negotiated < 1 || negotiated > PROTO_VERSION)) {
        // Hub claims a negotiated version we cannot speak: same handling as
        // an explicit proto_mismatch refusal (slow retry, no fast loop).
        this.log(`welcome.protoVersion=${negotiated} 超出支持范围，断开慢重试`);
        this.slowRetry = true;
        this.slowState = 'waiting';
        this.setState('waiting', '协议版本不兼容，请更新扩展或 hub');
        if (this.socket) {
          try { this.socket.close(1000, 'proto mismatch'); } catch { /* ignore */ }
        }
        return;
      }
      const ping = this.welcome.pingIntervalMs;
      this.pingIntervalMs = Number.isFinite(ping) && ping >= 1000 ? ping : 20_000;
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
    if (code === 'unauthorized') {
      // Token invalid/revoked/bound elsewhere: clear it and go back to the
      // pairing flow; the console confirms the new token (§2.1).
      this.reconnectNow = true;
      this.setState('waiting', '令牌无效，正在重新配对…');
      this.pairingWrite = this.clearPairing().catch(() => {});
    } else if (SLOW_RETRY_CODES.has(code)) {
      this.slowRetry = true;
      this.slowState = 'waiting';
      this.setState('waiting', message);
    }
    // Hub disconnects after a refused hello; onclose schedules the retry.
    // If it does not, close ourselves so the retry path still runs.
    if (this.socket) {
      try { this.socket.close(1000, 'hello refused'); } catch { /* ignore */ }
    }
  }

  // pair_request ack/refusal. Ack = pending on the hub console; the decision
  // arrives later as a pair_result / pair_rejected event on this connection.
  onPairResponse(frame, gen) {
    this.clearTimer('handshakeTimer');
    if (frame.ok && frame.result?.pending) {
      const name = frame.result.suggestedName || '';
      this.setState('pairing', `等待 hub 控制台确认配对${name ? `（节点名 ${name}）` : ''}：hub 控制台主界面顶部（或设置 → 专用扩展）`);
      const expires = Number(frame.result.expiresInMs);
      const waitMs = Number.isFinite(expires) && expires > 0 ? expires + 5_000 : 10 * 60_000;
      this.handshakeTimer = this.timers.setTimeout(() => {
        if (gen !== this.generation) return;
        this.log('配对确认超时，断开后重新请求');
        this.pairRetryMs = PAIR_RETRY_MS;
        if (this.socket) {
          try { this.socket.close(1000, 'pair timeout'); } catch { /* ignore */ }
        }
      }, waitMs);
      return;
    }
    const code = frame.error?.code || 'internal';
    const message = truncateMessage(frame.error?.message || code);
    this.log(`pair_request 被拒绝：${code} ${message}`);
    this.pairRetryMs = code === 'proto_mismatch' ? SLOW_RETRY_MS : PAIR_RETRY_MS;
    this.setState('waiting', code === 'pair_rate_limited' ? '配对请求过于频繁，稍后自动重试' : message);
    if (this.socket) {
      try { this.socket.close(1000, 'pair refused'); } catch { /* ignore */ }
    }
  }

  async onPairEvent(frame, gen) {
    if (!this.pairing) return;
    const params = frame.params || {};
    if (params.requestId && this.pairRequestId && params.requestId !== this.pairRequestId) return;
    this.clearTimer('handshakeTimer');
    if (frame.event === 'pair_result') {
      const { token, browserId } = params;
      if (!token || !validBrowserId(browserId)) {
        this.log('pair_result 缺少有效 token/browserId，忽略');
        return;
      }
      // Flag before any await: the hub closes right after pair_result and
      // that close must take the immediate-reconnect path, not backoff.
      this.reconnectNow = true;
      this.setState('waiting', `已配对为 ${browserId}，连接中…`);
      this.pairingWrite = (async () => {
        await this.savePairing({
          token, browserId,
          hubUrl: this.currentHubUrl,
          pairedHost: hostOfHubUrl(this.currentHubUrl),
        });
      })();
      const saved = await this.pairingWrite.then(() => true, () => false);
      if (saved) {
        // pair_ack (§2.1): only now does the hub count the token delivered;
        // without it the hub rolls the token back instead of leaving an
        // orphan bound to this name. Sent before our own close below, so
        // frame order on the socket guarantees the hub sees it first.
        this.sendRaw({ event: 'pair_ack', params: { requestId: params.requestId || this.pairRequestId } });
      } else {
        this.log('pair_result 落盘失败，不回 pair_ack（hub 将回滚令牌）');
        this.reconnectNow = false;
        this.pairRetryMs = PAIR_RETRY_MS;
      }
      if (gen !== this.generation) return;
      this.log(`配对成功：节点 ${browserId}，重连 hello`);
    } else {
      const reason = params.reason || 'rejected';
      this.log(`配对未通过：${reason}`);
      this.pairRetryMs = reason === 'rejected' ? PAIR_REJECTED_RETRY_MS : PAIR_RETRY_MS;
      this.setState('waiting', reason === 'rejected' ? 'hub 控制台拒绝了配对，稍后自动重试（或在选项页点「重新配对」）' : '配对请求已过期，稍后自动重试');
    }
    // The hub closes after the decision; close ourselves too so the retry /
    // hello path runs even if its close frame is lost.
    if (this.socket) {
      try { this.socket.close(1000, 'pair decided'); } catch { /* ignore */ }
    }
  }

  async dispatch(frame) {
    const { id, method } = frame;
    const params = frame.params && typeof frame.params === 'object' ? frame.params : {};
    const handler = this.handlers[method];
    if (!handler) {
      this.sendRaw({
        id,
        ok: false,
        error: {
          code: 'unknown_method',
          message: `unknown method: ${method} (extension ${EXT_VERSION}, proto ${PROTO_VERSION}): 请升级这台机器上的扩展（重新加载 extension/ 文件夹）`,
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
