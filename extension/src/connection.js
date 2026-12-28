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
  pairingKeyOfHubUrl,
  truncateMessage,
  validBrowserId,
} from './protocol.js';

// Armed the moment createSocket returns: a half-open socket that never
// fires onopen/onclose must not wedge the connection in `connecting`
// (alarms would see that state and do nothing forever).
const HANDSHAKE_TIMEOUT_MS = 5_000;
// After pair_result / unauthorized we wait for the hub's close before the
// immediate reconnect (frame order vs pair_ack), but not forever: if the
// close frame is lost, this grace timer runs the reconnect path itself.
const CLOSE_GRACE_MS = 5_000;
// Current hubs ping every 5 s (15 s no-frame death). The 25 s ceiling
// is retained for compatibility: an old hub still pinging every 20 s
// must not be watchdog-killed at 15 s, and an absurd hub value must not
// let a half-open socket go unnoticed for minutes.
const DEFAULT_PING_INTERVAL_MS = 5_000;
const MAX_PING_INTERVAL_MS = 25_000;
// Reconnect backoff resets only after a connection proves stable.
// With 15 s death detection, virtual-NIC flapping could otherwise
// cycle connect -> hello -> drop every ~16 s at the 1 s first delay,
// repeatedly triggering claim/startup checks (reconnect storm).
const STABLE_CONNECTION_MS = 60_000;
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
  //   getConfig: async () => ({ hubUrl, token?, browserId?, pairedHost?, browserKind?, paused?, pairRequested? })
  //   savePairing: async ({ token, browserId, hubUrl, pairedHost }) => void  // pair_result landed
  //   clearPairing: async () => void  // token revoked/invalid/address changed: back to pairing
  //   loadRetryState: async () => ({ retryNotBefore, state, detail } | null)
  //   saveRetryState: async (state | null) => void
  //     Retry waits (pair rejection, slow retry, superseded) persist across
  //     SW recycling: a cold-started SW woken by the 1-minute alarm must
  //     not punch through a 5-minute wait just because its timers died.
  //   onDisconnected: () => void      // socket dropped: abort page-side upload assemblies
  //   createSocket: (url) => WebSocket-like { send, close, onopen, onmessage, onclose, onerror }
  //   handlers: { method: async (params) => result }
  //   onConnected: (welcome) => void   // after hello succeeds
  //   onState: (state) => void         // options-page status
  //   log: (msg) => void
  //   logEvent: (level, category, msg) => void  // diagnostic log panel
  //     (src/logbook.js); state changes are reported only through it,
  //     pair/dispatch failures fall back to log when it is absent
  //   timers: { setTimeout, clearTimeout } (injectable for tests)
  //   random: () => [0,1)
  //   now: () => ms epoch (injectable for tests)
  constructor(opts) {
    this.getConfig = opts.getConfig;
    this.savePairing = opts.savePairing || (async () => {});
    this.saveBrowserId = opts.saveBrowserId || (async () => {});
    this.savePairRequestId = opts.savePairRequestId || (async () => {});
    this.clearPairing = opts.clearPairing || (async () => {});
    this.loadRetryState = opts.loadRetryState || (async () => null);
    this.saveRetryState = opts.saveRetryState || (async () => {});
    this.randomId = opts.randomId || (() => globalThis.crypto?.randomUUID?.() || `r-${Math.random().toString(36).slice(2)}-${Date.now().toString(36)}`);
    this.createSocket = opts.createSocket;
    this.handlers = opts.handlers || {};
    this.onConnected = opts.onConnected || (() => {});
    this.onDisconnected = opts.onDisconnected || (() => {});
    this.onState = opts.onState || (() => {});
    this.log = opts.log || (() => {});
    this.logEvent = opts.logEvent || null;
    this.lastLoggedState = null;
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
    this.stableTimer = null;
    this.closeTimer = null;
    this.connecting = null;
    this.ensuring = null;
    // Persisted retry wait (see loadRetryState): epoch ms before which no
    // connect attempt may start, plus the state/detail to report meanwhile.
    this.retryNotBefore = null;
    this.retryState = null;
    this.retryDetail = '';
    this.retryLoaded = false;
    this.retryLoadPromise = null;
    this.retryPersistChain = Promise.resolve();
    this.pingIntervalMs = DEFAULT_PING_INTERVAL_MS;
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
    // Diagnostic log: one entry per distinct state+detail. ensureConnected
    // re-asserts the retry-wait state on every alarm wake; without the
    // dedupe that alone would fill the ring. (The logbook also merges
    // repeats, but a state that never changed is not an event at all.)
    const key = `${state}|${detail}`;
    if (this.logEvent && key !== this.lastLoggedState) {
      this.lastLoggedState = key;
      const level = state === 'connected' || state === 'connecting'
        || state === 'handshaking' || state === 'pairing' || state === 'idle'
        ? 'info' : 'warn';
      this.logEvent(level, 'connection', `状态 ${state}${detail ? `：${detail}` : ''}`);
    }
  }

  // Pair/dispatch diagnostics: structured when the log panel is wired,
  // plain log otherwise (they were console-only before the panel).
  emitLog(level, category, message) {
    if (this.logEvent) this.logEvent(level, category, message);
    else this.log(message);
  }

  // Retry waits persist (storage.local via background glue) so neither the
  // 1-minute alarm nor an SW recycle can punch through them. Writes are
  // serialised on a chain: a slow save must not land after a later clear
  // (restart / successful hello) and resurrect an old wait.
  persistRetryState() {
    const snapshot = this.retryNotBefore != null
      ? { retryNotBefore: this.retryNotBefore, state: this.retryState, detail: this.retryDetail }
      : null;
    this.retryPersistChain = this.retryPersistChain
      .then(() => this.saveRetryState(snapshot))
      .catch((e) => this.log(`retry 状态保存失败：${truncateMessage(e?.message || e)}`));
    return this.retryPersistChain;
  }

  setRetryWait(notBefore, state, detail) {
    this.retryNotBefore = notBefore;
    this.retryState = state;
    this.retryDetail = detail;
    this.persistRetryState();
  }

  clearRetryWait(force = false) {
    // force: persist the clear even when this lifetime never loaded a
    // wait (restart before first ensure, expired leftover in storage),
    // or the stored wait would resurrect on the next SW recycle.
    if (!force && this.retryNotBefore == null && this.retryState == null) return;
    this.retryNotBefore = null;
    this.retryState = null;
    this.retryDetail = '';
    this.supersededAt = null;
    this.persistRetryState();
  }

  async loadRetryWait(gen) {
    if (this.retryLoaded) return;
    if (this.retryLoadPromise) return this.retryLoadPromise;
    this.retryLoadPromise = (async () => {
      let saved = null;
      try {
        saved = await this.loadRetryState();
      } catch (e) {
        this.log(`retry 状态读取失败：${truncateMessage(e?.message || e)}`);
      }
      // A restart during the load already cleared the wait on purpose;
      // the stale snapshot must not re-apply it.
      if (gen !== this.generation || this.retryLoaded) return;
      this.retryLoaded = true;
      const notBefore = Number(saved?.retryNotBefore);
      if (Number.isFinite(notBefore) && notBefore > this.now()) {
        this.retryNotBefore = notBefore;
        this.retryState = saved.state === 'superseded' ? 'superseded' : 'waiting';
        this.retryDetail = typeof saved.detail === 'string' ? saved.detail : '';
        if (this.retryState === 'superseded') {
          this.supersededAt = notBefore - SUPERSEDED_RETRY_MS;
        }
      } else if (saved) {
        this.clearRetryWait(true); // expired leftover: drop it from storage
      }
    })().finally(() => { this.retryLoadPromise = null; });
    return this.retryLoadPromise;
  }

  armReconnectTimer(delayMs) {
    this.clearTimer('reconnectTimer');
    this.reconnectTimer = this.timers.setTimeout(() => {
      this.reconnectTimer = null;
      if (this.stopped) return;
      if (this.retryNotBefore != null && this.now() < this.retryNotBefore) {
        // Clock/timer skew (or a manual clock in tests): wait the rest.
        this.armReconnectTimer(this.retryNotBefore - this.now());
        return;
      }
      this.clearRetryWait();
      if (this.state === 'waiting' || this.state === 'superseded') this.setState('idle');
      this.ensureConnected();
    }, Math.max(0, delayMs));
  }

  // Idempotent: safe to call from SW start, alarms, options changes.
  // Alarms in particular must respect an in-progress retry wait instead
  // of clearing its timer and connecting immediately.
  async ensureConnected() {
    if (this.stopped) return;
    if (this.ensuring) return this.ensuring;
    const gen = this.generation;
    const run = (async () => {
      await this.loadRetryWait(gen);
      if (this.stopped || gen !== this.generation) return;
      // A socket exists: connecting/handshaking/pairing/connected, or a
      // refusal whose close we are still waiting on. Never stack a second
      // connect on top of it (the timeouts below unwedge a dead socket).
      if (this.socket) return;
      if (this.reconnectNow || this.clearingPairing) return;
      if (this.retryNotBefore != null && this.now() < this.retryNotBefore) {
        this.setState(this.retryState || 'waiting', this.retryDetail || this.detail);
        if (this.reconnectTimer == null) {
          this.armReconnectTimer(this.retryNotBefore - this.now());
        }
        return;
      }
      if (this.retryNotBefore != null) {
        this.clearRetryWait();
        this.clearTimer('reconnectTimer');
      }
      if (this.state === 'waiting' || this.state === 'superseded') this.setState('idle');
      if (this.connecting) return this.connecting;
      const connecting = this.connect(gen);
      this.connecting = connecting;
      try {
        await connecting;
      } finally {
        if (this.connecting === connecting) this.connecting = null;
      }
    })();
    this.ensuring = run;
    try {
      await run;
    } finally {
      if (this.ensuring === run) this.ensuring = null;
    }
  }

  // Config changed (options page): drop everything and reconnect fresh.
  // Explicit user action, so it also clears any persisted retry wait.
  // An in-flight connect() from before the restart must not win: the
  // generation bump makes it abort at its next await, and clearing
  // ensuring/connecting lets this restart start its own connect instead
  // of awaiting (and being satisfied by) the stale one.
  async restart() {
    this.generation += 1;
    this.attempt = 0;
    this.slowRetry = false;
    this.pairRetryMs = null;
    this.reconnectNow = false;
    this.pairingWrite = null;
    this.clearingPairing = null;
    this.supersededAt = null;
    this.ensuring = null;
    this.connecting = null;
    this.retryLoaded = true;
    this.clearRetryWait(true);
    this.clearTimer('reconnectTimer');
    this.clearTimer('handshakeTimer');
    this.clearTimer('watchdogTimer');
    this.clearTimer('stableTimer');
    this.clearTimer('closeTimer');
    const socket = this.socket;
    this.socket = null;
    this.welcome = null;
    if (socket) {
      try { socket.close(1000, 'config changed'); } catch { /* already gone */ }
      try { this.onDisconnected(); } catch { /* cleanup only */ }
    }
    this.setState('idle');
    await this.retryPersistChain.catch(() => {});
    await this.ensureConnected();
  }

  stop() {
    this.stopped = true;
    this.generation += 1;
    this.ensuring = null;
    this.connecting = null;
    this.clearTimer('reconnectTimer');
    this.clearTimer('handshakeTimer');
    this.clearTimer('watchdogTimer');
    this.clearTimer('stableTimer');
    this.clearTimer('closeTimer');
    if (this.socket) {
      try { this.socket.close(1000, 'stopped'); } catch { /* ignore */ }
      this.socket = null;
    }
    this.setState('idle');
  }

  // startGen is the generation ensureConnected captured: a restart/stop
  // during any await below bumps it, and this stale connect must abort
  // instead of creating a socket with the old config over the new one.
  // Any exception (getConfig, clearPairing, createSocket) schedules a
  // backoff reconnect instead of wedging in idle/connecting with an
  // unhandled rejection on the alarm path.
  async connect(startGen) {
    const stale = () => this.stopped || startGen !== this.generation;
    let config;
    let gen;
    let socket;
    try {
      config = await this.getConfig();
      if (stale()) return;
      if (!config || config.paused) {
        this.setState('unpaired', '已断开配对：在选项页点「配对/连接」');
        return;
      }
      // Paired (stored token + hub-assigned browserId + pairedHost matching the
      // current address) -> hello and auto-reconnect. Unpaired extensions do
      // NOT connect on their own (April 2026-12-24): pair_request only after
      // the user fills the hub address in options and clicks 配对/连接, which
      // persists pairRequested. A token is only valid for
      // the scheme://host:port it was paired with (§10): changing the hub
      // address — including ws<->wss on the same host:port — means
      // disconnecting from the old hub, clearing the old pairing and asking
      // the new address afresh — never hello-ing the old token to a new
      // address or over a different protocol. A token without a usable
      // browserId (old link flow), without pairedHost (paired before this
      // binding existed), or with a pre-scheme pairedHost (bare host:port,
      // protocol unknown) is likewise dropped and re-paired.
      const pairingKey = pairingKeyOfHubUrl(config.hubUrl);
      this.currentHubUrl = config.hubUrl;
      this.pairing = !(config.token && validBrowserId(config.browserId)
        && config.pairedHost && pairingKey && config.pairedHost === pairingKey);
      const pairRequested = !!config.pairRequested;
      if (this.pairing && config.token) {
        if (config.pairedHost && pairingKey && config.pairedHost !== pairingKey) {
          this.log(`hub 地址已变更（${config.pairedHost} -> ${pairingKey}），清除旧配对`);
        }
        await this.clearPairing();
        if (stale()) return;
      }
      if (this.pairing && !pairRequested) {
        this.setState('unpaired', '未配对：在扩展选项页填写 hub 地址并点「配对/连接」');
        return;
      }
      gen = ++this.generation;
      this.setState('connecting', config.hubUrl);
      try {
        socket = this.createSocket(config.hubUrl);
      } catch (e) {
        this.scheduleReconnect(`无法创建连接：${truncateMessage(e?.message || e)}`);
        return;
      }
    } catch (e) {
      if (!stale()) {
        this.scheduleReconnect(`连接失败：${truncateMessage(e?.message || e)}`);
      }
      return;
    }
    this.socket = socket;
    // Arm the connect+handshake deadline immediately, not in onopen: a
    // half-open socket that never opens (or never closes) times out here
    // and schedules its own reconnect without depending on onclose.
    this.clearTimer('handshakeTimer');
    this.handshakeTimer = this.timers.setTimeout(() => {
      this.handshakeTimer = null;
      this.log('连接/握手超时，断开重连');
      this.failConnection(gen, socket, '连接/握手超时，稍后重连');
    }, HANDSHAKE_TIMEOUT_MS);

    socket.onopen = () => {
      if (gen !== this.generation || this.socket !== socket) return;
      this.setState('handshaking');
      let sent;
      if (this.pairing) {
        // Persisted across SW recycles/reconnects: the hub rebinds the same
        // pending card instead of replacing it under the console.
        this.pairRequestId = config.pairRequestId || this.randomId();
        if (!config.pairRequestId) this.savePairRequestId(this.pairRequestId).catch(() => {});
        sent = this.sendRaw({
          id: 'x-0',
          method: 'pair_request',
          params: {
            browserKind: config.browserKind || 'unknown',
            extVersion: EXT_VERSION,
            protoVersion: PROTO_VERSION,
            requestId: this.pairRequestId,
          },
        }, { socket, gen });
      } else {
        sent = this.sendRaw({
          id: 'x-0',
          method: 'hello',
          params: {
            browserId: (this.helloBrowserId = config.browserId),
            extVersion: EXT_VERSION,
            protoVersion: PROTO_VERSION,
            token: config.token,
          },
        }, { socket, gen });
      }
      if (!sent) this.failConnection(gen, socket, '握手帧发送失败，稍后重连');
    };

    socket.onmessage = (event) => {
      if (gen !== this.generation || this.socket !== socket) return;
      const text = typeof event.data === 'string' ? event.data : String(event.data ?? '');
      this.onFrame(text, gen, socket);
    };

    socket.onerror = () => {
      // onclose follows; nothing to do here.
    };

    socket.onclose = (event) => {
      if (gen !== this.generation || this.socket !== socket) return;
      this.socket = null;
      this.welcome = null;
      this.clearTimer('handshakeTimer');
      this.clearTimer('watchdogTimer');
      this.clearTimer('stableTimer');
      this.clearTimer('closeTimer');
      // Page-side upload assemblies cannot outlive the connection that was
      // feeding them (§4): abort locally instead of leaving up to 64 MiB in
      // the page until expiry/navigation.
      try { this.onDisconnected(); } catch { /* cleanup only */ }
      if (this.stopped) return;
      if (event && event.code === 4001) {
        // Same browserId + same token reconnected elsewhere (protocol §2.6):
        // the newer connection owns the claim; do not fight it. The wait
        // persists, so an SW recycle + alarm cannot fight it either.
        this.supersededAt = this.now();
        this.scheduleReconnect(
          '已被同一浏览器的新连接取代', SUPERSEDED_RETRY_MS,
          { state: 'superseded', countAttempt: false },
        );
        return;
      }
      if (this.reconnectNow) {
        this.runReconnectNow(gen);
        return;
      }
      if (event && event.code === 4003 && !this.pairing) {
        // Token revoked while connected: drop it and fall back to pairing.
        // ensureConnected stays out while the clear is in flight, or it
        // would hello the revoked token again.
        this.emitLog('warn', 'pair', '令牌已被 hub 吊销，清除后等待手动重新配对');
        const clearing = this.clearPairing().catch(() => {}).finally(() => {
          if (this.clearingPairing === clearing) this.clearingPairing = null;
          if (this.stopped || gen !== this.generation) return;
          this.attempt = 0;
          this.setState('idle');
          this.ensureConnected();
        });
        this.clearingPairing = clearing;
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
        this.scheduleReconnect(detail, delay);
        return;
      }
      if (this.slowRetry) {
        this.slowRetry = false;
        this.scheduleReconnect(this.detail, SLOW_RETRY_MS);
        return;
      }
      this.scheduleReconnect('与 hub 的连接已断开');
    };
  }

  scheduleReconnect(detail, delayMs, { state = 'waiting', countAttempt = true } = {}) {
    if (this.stopped) return;
    const delay = delayMs ?? backoffMs(this.attempt, this.random);
    if (countAttempt) this.attempt += 1;
    this.setState(state, detail);
    // Persist the deadline, not just the timer: the timer dies with the
    // SW, the deadline must not (alarm wakeups respect it, see ensure).
    this.setRetryWait(this.now() + delay, state, detail);
    this.armReconnectTimer(delay);
  }

  // Tear down a socket we have given up on (connect/handshake/watchdog/
  // pairing timeout, refusal) and schedule the retry ourselves. Never
  // wait for onclose: a half-open socket may never deliver it, and the
  // generation bump makes a late onclose/onmessage from it a no-op.
  failConnection(gen, socket, detail, delayMs, opts) {
    if (this.stopped || gen !== this.generation || this.socket !== socket) return false;
    this.generation += 1;
    this.clearTimer('handshakeTimer');
    this.clearTimer('watchdogTimer');
    this.clearTimer('stableTimer');
    this.clearTimer('closeTimer');
    this.socket = null;
    this.welcome = null;
    try { this.onDisconnected(); } catch { /* cleanup only */ }
    try { socket.close(1000, 'reconnecting'); } catch { /* already gone */ }
    this.scheduleReconnect(detail, delayMs, opts);
    return true;
  }

  // pair_result saved (or token cleared after unauthorized): reconnect at
  // once so the hello / fresh pair_request goes out without a backoff
  // wait. The hub closes right after pair_result, possibly before the
  // storage write lands: wait for the write, or getConfig would re-read
  // the old state. A restart meanwhile (generation moved) cancels this.
  runReconnectNow(gen) {
    this.reconnectNow = false;
    this.attempt = 0;
    const write = this.pairingWrite;
    this.pairingWrite = null;
    const go = () => {
      if (this.stopped || gen !== this.generation) return;
      this.setState('idle');
      this.ensureConnected();
    };
    if (write) write.catch(() => {}).finally(go);
    else go();
  }

  // We closed our side and are waiting for the hub's close before the
  // immediate reconnect (pair_ack frame order). If that close never
  // arrives, run the reconnect path after a grace period instead of
  // wedging in `waiting` with a dead socket ensureConnected skips over.
  armCloseGrace(gen, socket) {
    this.clearTimer('closeTimer');
    this.closeTimer = this.timers.setTimeout(() => {
      this.closeTimer = null;
      if (this.stopped || gen !== this.generation || this.socket !== socket) return;
      this.log('hub 未关闭连接，宽限期后自行重连');
      this.generation += 1;
      const nextGen = this.generation;
      this.clearTimer('handshakeTimer');
      this.clearTimer('watchdogTimer');
      this.clearTimer('stableTimer');
      this.socket = null;
      this.welcome = null;
      try { this.onDisconnected(); } catch { /* cleanup only */ }
      try { socket.close(1000, 'close grace expired'); } catch { /* ignore */ }
      if (this.reconnectNow) this.runReconnectNow(nextGen);
      else if (this.pairRetryMs) {
        const delay = this.pairRetryMs;
        this.pairRetryMs = null;
        this.scheduleReconnect(this.detail, delay);
      } else {
        this.scheduleReconnect('与 hub 的连接已断开');
      }
    }, CLOSE_GRACE_MS);
  }

  clearTimer(name) {
    if (this[name] != null) {
      this.timers.clearTimeout(this[name]);
      this[name] = null;
    }
  }

  // target {socket, gen} pins a frame to the connection that prompted it:
  // a late dispatch response / pair_ack must never leak onto a newer
  // socket that happens to be current when the async work finishes.
  sendRaw(frame, target = null) {
    const socket = target?.socket || this.socket;
    if (!socket) return false;
    if (target && (this.socket !== socket || this.generation !== target.gen)) return false;
    const text = JSON.stringify(frame);
    if (byteLength(text) > MAX_OUTBOUND_BYTES) {
      if (frame.id && frame.ok !== undefined) {
        // Replace an oversized response with a small too_large error.
        return this.sendRaw({
          id: frame.id,
          ok: false,
          error: { code: 'too_large', message: 'response exceeds 16 MiB frame cap' },
        }, target);
      }
      this.log(`丢弃超限事件帧 ${frame.event || ''}`);
      return false;
    }
    try {
      socket.send(text);
      return true;
    } catch {
      return false;
    }
  }

  sendEvent(event, params) {
    if (this.state !== 'connected') return false;
    return this.sendRaw({ event, params });
  }

  armWatchdog(gen, socket) {
    this.clearTimer('watchdogTimer');
    this.watchdogTimer = this.timers.setTimeout(() => {
      this.watchdogTimer = null;
      this.log('3×pingInterval 未收到 ping，主动断开重连');
      // Directly schedule the reconnect: a half-open socket's onclose
      // may never arrive to do it for us.
      this.failConnection(gen, socket, '与 hub 的连接已断开（ping 超时）');
    }, this.pingIntervalMs * 3);
  }

  onFrame(text, gen, socket) {
    const target = { socket, gen };
    if (byteLength(text) > MAX_INBOUND_BYTES) {
      // Oversized hub -> extension frame: answer too_large if it looks like a
      // request, never disconnect (protocol §1).
      let id = null;
      try { id = JSON.parse(text).id; } catch { /* unparseable */ }
      if (typeof id === 'string') {
        this.sendRaw({ id, ok: false, error: { code: 'too_large', message: 'frame exceeds 1 MiB cap' } }, target);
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
      if (this.pairing) this.onPairResponse(frame, gen, socket);
      else this.onHelloResponse(frame, gen, socket);
      return;
    }
    if (typeof frame.event === 'string') {
      if (frame.event === 'pair_result' || frame.event === 'pair_rejected') {
        this.onPairEvent(frame, gen, socket);
        return;
      }
      if (frame.event === 'ping') {
        this.sendRaw({ event: 'pong', params: {} }, target);
        if (this.state === 'connected') this.armWatchdog(gen, socket);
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
      this.dispatch(frame, gen, socket);
    }
  }

  onHelloResponse(frame, gen, socket) {
    this.clearTimer('handshakeTimer');
    if (frame.ok) {
      this.welcome = frame.result || {};
      const negotiated = this.welcome.protoVersion;
      if (typeof negotiated === 'number' && (negotiated < 1 || negotiated > PROTO_VERSION)) {
        // Hub claims a negotiated version we cannot speak: same handling as
        // an explicit proto_mismatch refusal (slow retry, no fast loop).
        // Schedule it ourselves; do not depend on the hub's close arriving.
        this.log(`welcome.protoVersion=${negotiated} 超出支持范围，断开慢重试`);
        this.welcome = null;
        this.failConnection(gen, socket, '协议版本不兼容，请更新扩展或 hub', SLOW_RETRY_MS);
        return;
      }
      const ping = this.welcome.pingIntervalMs;
      this.pingIntervalMs = Number.isFinite(ping) && ping >= 1000
        ? Math.min(ping, MAX_PING_INTERVAL_MS)
        : DEFAULT_PING_INTERVAL_MS;
      // Node renamed on the hub: welcome carries the current name; sync
      // local storage so the next hello uses it (old name was an alias).
      if (validBrowserId(this.welcome.browserId) && this.welcome.browserId !== this.helloBrowserId) {
        const renamed = this.welcome.browserId;
        this.saveBrowserId(renamed).catch((e) => this.log(`节点名同步保存失败（下次连接重试）: ${e?.message || e}`));
      }
      // Do not reset backoff on hello alone: a flapping link that
      // survives only seconds must keep backing off. Reset after
      // STABLE_CONNECTION_MS on this same socket/generation.
      this.clearTimer('stableTimer');
      this.stableTimer = this.timers.setTimeout(() => {
        this.stableTimer = null;
        if (this.stopped || gen !== this.generation || this.socket !== socket
          || this.state !== 'connected') return;
        this.attempt = 0;
      }, STABLE_CONNECTION_MS);
      this.slowRetry = false;
      this.clearRetryWait();
      this.setState('connected', this.welcome.hubVersion ? `hub ${this.welcome.hubVersion}` : '');
      this.armWatchdog(gen, socket);
      try {
        this.onConnected(this.welcome);
      } catch (e) {
        this.log(`onConnected 失败：${truncateMessage(e?.message || e)}`);
      }
      return;
    }
    const code = frame.error?.code || 'internal';
    const message = truncateMessage(frame.error?.message || code);
    this.emitLog('warn', 'connection', `hello 被拒绝：${code} ${message}`);
    if (code === 'unauthorized') {
      // Token invalid/revoked/bound elsewhere: clear it and stop. Re-pairing
      // is manual now — the user clicks 配对/连接 in options (§2.1).
      this.reconnectNow = true;
      this.setState('waiting', '令牌无效，已清除；在选项页点「配对/连接」重新配对');
      this.pairingWrite = this.clearPairing().catch(() => {});
      try { socket.close(1000, 'hello refused'); } catch { /* ignore */ }
      this.armCloseGrace(gen, socket);
    } else if (SLOW_RETRY_CODES.has(code)) {
      this.failConnection(gen, socket, message, SLOW_RETRY_MS);
    } else {
      this.failConnection(gen, socket, message);
    }
  }

  // pair_request ack/refusal. Ack = pending on the hub console; the decision
  // arrives later as a pair_result / pair_rejected event on this connection.
  onPairResponse(frame, gen, socket) {
    this.clearTimer('handshakeTimer');
    if (frame.ok && frame.result?.pending) {
      const name = frame.result.suggestedName || '';
      this.emitLog('info', 'pair', `pair_request 已送达，等待 hub 控制台确认${name ? `（建议节点名 ${name}）` : ''}`);
      this.setState('pairing', `等待 hub 控制台确认配对${name ? `（节点名 ${name}）` : ''}：hub 控制台主界面顶部（或设置 → 专用扩展）`);
      const expires = Number(frame.result.expiresInMs);
      const waitMs = Number.isFinite(expires) && expires > 0 ? expires + 5_000 : 10 * 60_000;
      this.handshakeTimer = this.timers.setTimeout(() => {
        this.handshakeTimer = null;
        this.log('配对确认超时，断开后重新请求');
        this.failConnection(gen, socket, '配对确认超时，稍后自动重新请求', PAIR_RETRY_MS);
      }, waitMs);
      return;
    }
    const code = frame.error?.code || 'internal';
    const message = truncateMessage(frame.error?.message || code);
    this.emitLog('warn', 'pair', `pair_request 被拒绝：${code} ${message}`);
    if (code === 'proto_mismatch') {
      // Retrying cannot fix a protocol mismatch: stop until the user
      // updates the extension and clicks 配对/连接 again.
      this.clearPairing().catch(() => {});
      this.failConnection(gen, socket, message + '；更新扩展后在选项页重新点「配对/连接」', SLOW_RETRY_MS);
      return;
    }
    const delay = PAIR_RETRY_MS;
    const detail = code === 'pair_rate_limited' ? '配对请求过于频繁，稍后自动重试' : message;
    this.failConnection(gen, socket, detail, delay);
  }

  async onPairEvent(frame, gen, socket) {
    if (!this.pairing || gen !== this.generation || this.socket !== socket) return;
    const params = frame.params || {};
    if (params.requestId && this.pairRequestId && params.requestId !== this.pairRequestId) return;
    this.clearTimer('handshakeTimer');
    if (frame.event === 'pair_result') {
      const { token, browserId } = params;
      if (!token || !validBrowserId(browserId)) {
        this.emitLog('warn', 'pair', 'pair_result 缺少有效 token/browserId，忽略');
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
          pairedHost: pairingKeyOfHubUrl(this.currentHubUrl),
        });
      })();
      const saved = await this.pairingWrite.then(() => true, () => false);
      // A restart/replacement during the storage write owns the current
      // socket now: acking or closing it from this stale pairing would
      // corrupt the new connection.
      if (gen !== this.generation || this.socket !== socket) return;
      if (saved) {
        // pair_ack (§2.1): only now does the hub count the token delivered;
        // without it the hub rolls the token back instead of leaving an
        // orphan bound to this name. Sent before our own close below, so
        // frame order on the socket guarantees the hub sees it first.
        this.sendRaw(
          { event: 'pair_ack', params: { requestId: params.requestId || this.pairRequestId } },
          { socket, gen },
        );
        this.emitLog('info', 'pair', `配对成功：节点 ${browserId}，重连 hello`);
        try { socket.close(1000, 'pair decided'); } catch { /* ignore */ }
        this.armCloseGrace(gen, socket);
      } else {
        this.emitLog('error', 'pair', 'pair_result 落盘失败，不回 pair_ack（hub 将回滚令牌）');
        this.reconnectNow = false;
        this.failConnection(gen, socket, '配对结果保存失败，稍后自动重试', PAIR_RETRY_MS);
      }
    } else {
      const reason = params.reason || 'rejected';
      this.emitLog('warn', 'pair', `配对未通过：${reason}`);
      // Manual pairing: a rejection/expiry ends this request. Clearing the
      // pairing drops pairRequested, so no new card appears until the user
      // clicks 配对/连接 again.
      this.clearPairing().catch(() => {});
      const detail = reason === 'rejected'
        ? 'hub 控制台拒绝了配对；在选项页点「配对/连接」可重新请求'
        : '配对请求已过期；在选项页点「配对/连接」可重新请求';
      this.failConnection(gen, socket, detail, PAIR_RETRY_MS);
    }
  }

  // The response is pinned to the socket/generation that carried the
  // request: if that connection drops and a new one replaces it while
  // the handler is still running, the late result is dropped instead of
  // being answered on the new socket under a stale request id. On
  // timeout the dispatch is marked abandoned (and its AbortSignal
  // fires) before the timeout error goes out, so a handler finishing
  // afterwards can neither send a second response nor be mistaken for
  // still-owned work by handlers that check the flag.
  async dispatch(frame, gen, socket) {
    const target = { socket, gen };
    const { id, method } = frame;
    const params = frame.params && typeof frame.params === 'object' ? frame.params : {};
    const handler = this.handlers[method];
    if (!handler) {
      this.emitLog('warn', 'dispatch', `未知方法 ${method}（扩展 ${EXT_VERSION}，请升级扩展）`);
      this.sendRaw({
        id,
        ok: false,
        error: {
          code: 'unknown_method',
          message: `unknown method: ${method} (extension ${EXT_VERSION}, proto ${PROTO_VERSION}): 请升级这台机器上的扩展（重新加载 extension/ 文件夹）`,
        },
      }, target);
      return;
    }
    // Hub budget wins when present (plus slack for the reply frame): a
    // 30 s hub eval must not sit in dispatch for the 120 s method cap,
    // piling up behind a hung page while the hub already moved on.
    const capMs = METHOD_TIMEOUTS_MS[method] ?? 30_000;
    const hubMs = Number(frame.deadlineMs);
    const timeoutMs = Number.isFinite(hubMs) && hubMs > 0 ? Math.min(capMs, hubMs + 2000) : capMs;
    const controller = typeof AbortController === 'function' ? new AbortController() : null;
    const t0 = this.now();
    const site = typeof params.site === 'string' ? params.site : '-';
    // Key state-changing methods get a success line too (April 2026-12-24:
    // 日志要能定位频繁切换/断开问题): req id + site + ms + result, never
    // params (eval expressions / message text stay out of the log).
    const KEY_METHODS = new Set(['navigate', 'open', 'claim', 'release', 'close', 'close_tab', 'prune', 'click', 'fill', 'press']);
    const state = { abandoned: false };
    const context = {
      signal: controller?.signal,
      diag: {},
      get abandoned() { return state.abandoned; },
    };
    const diagSuffix = () => {
      const d = context.diag || {};
      const parts = [];
      if (d.evalOp) parts.push(`eval_op=${d.evalOp}`);
      if (d.queueWaitMs != null) parts.push(`queue_wait_ms=${d.queueWaitMs}`);
      if (d.startedAt != null) parts.push(`run_ms=${Math.max(0, this.now() - d.startedAt)}`);
      else if (d.queueWaitMs == null) parts.push('phase=queued');
      if (d.discarded != null) parts.push(`discarded=${d.discarded} frozen=${d.frozen} active=${d.active} lastAccessed=${d.lastAccessed}`);
      if (d.claimWaited) parts.push('claim_waited=true');
      return parts.length ? ' ' + parts.join(' ') : '';
    };
    await new Promise((resolve) => {
      let settled = false;
      const finish = (frameOut) => {
        if (settled) return;
        settled = true;
        this.timers.clearTimeout(timer);
        if (frameOut) this.sendRaw(frameOut, target);
        resolve();
      };
      const timer = this.timers.setTimeout(() => {
        this.emitLog('error', 'dispatch', `op=${method} req=${id} site=${site} ms=${this.now() - t0} result=timeout cap=${timeoutMs}${diagSuffix()}`);
        state.abandoned = true;
        try { controller?.abort(); } catch { /* ignore */ }
        finish({
          id,
          ok: false,
          // outcome=unknown (P0-5): the request was dispatched and may
          // still land in the page; the hub must not auto-resend it.
          // The abandoned flag stops the handler taking further steps.
          error: { code: 'timeout', outcome: 'unknown', message: `timed out after ${timeoutMs} ms waiting for page` },
        });
      }, timeoutMs);
      Promise.resolve()
        .then(() => handler(params, context))
        .then(
          (result) => {
            if (!state.abandoned) {
              if (KEY_METHODS.has(method) || (method === 'eval' && this.now() - t0 > 3000)) {
                const via = result && typeof result === 'object' && result.via ? ` via=${result.via}` : '';
                this.emitLog('info', 'dispatch', `op=${method} req=${id} site=${site} ms=${this.now() - t0} result=ok${via}${diagSuffix()}`);
              }
              finish({ id, ok: true, result: result ?? {} });
            } else {
              this.emitLog('warn', 'dispatch', `op=${method} req=${id} site=${site} ms=${this.now() - t0} result=abandoned_late`);
              finish(null);
            }
          },
          (e) => {
            if (state.abandoned) { finish(null); return; }
            const code = e instanceof ExtError ? e.code : 'internal';
            // Routine protocol refusals (not_actionable / stale_ref / ...)
            // are warn; an unexpected internal throw is the error case.
            this.emitLog(e instanceof ExtError ? 'warn' : 'error', 'dispatch',
              `op=${method} req=${id} site=${site} ms=${this.now() - t0} result=error code=${code}${diagSuffix()} err="${truncateMessage(e?.message || String(e))}"`);
            finish({
              id,
              ok: false,
              error: { code, message: truncateMessage(e?.message || String(e)) },
            });
          },
        );
    });
  }
}
