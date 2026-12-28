(async () => {
  // muse borrowed-page-connection adapter (2026-12-25, probe phases 1-6
  // + April's send logs). Everything goes through the page's own gateway
  // snapshot sendRequest; no DOM anywhere, no fallback: a shape we do
  // not recognise errors with its top-level keys, never empty-ok.
  // Confirmed by probe logs:
  //   sessions.list{include_peer_sidechats,view?}
  //     -> {sessions:[{session_id,title,status,is_primary,is_thread,
  //          archived,pinned,unread_count,updated_at_ms,snippet,...}]}
  //   chat.history{limit,transcript_mode,session_id}
  //     -> {channel,chat_events:[{message_id,display_text,event_name,
  //          chat_context:{chat_id,chat_kind},...}],has_more,
  //          transcript_revision}
  //   chat.stream{message,node_id,capabilities,session_id,timezone,
  //          metadata,message_hint_id}
  //     -> {channel,is_thread,message_id,reply_to_message_id,session_id}
  //   session.delete -> {deleted,root_agent_id,session_id}
  //   widgets.state.set{base_version,mutation_id,state,widget_id}
  // node_id / capabilities values are NOT guessed: a capture tap wraps
  // sendRequest and records them verbatim from the page's own
  // chat.stream / node.register / chat.subscribe calls (persisted in
  // localStorage, non-secret). Until captured, chat.stream is attempted
  // without them and a rejection surfaces with that hint.
  const req = {{=req}};
  const str = (...vals) => {
    for (const v of vals) if (typeof v === 'string' && v) return v;
    return '';
  };
  const topKeys = (v) => (v && typeof v === 'object' ? Object.keys(v).slice(0, 20).join(',') : typeof v);
  // Background-tab timers are intensively throttled (hidden >5 min:
  // setTimeout clamped to ~1/min), which hung every eval to its cap
  // while the page itself was fine (April 2026-12-25 13:41 logs:
  // muse eval timeouts, hark normal, focus fixed it). MessageChannel
  // macrotasks are not timer-throttled, so all waiting below yields
  // through a channel and checks the wall clock. Bounded by op
  // budgets; each yield still lets page/WS tasks run.
  const tick = () => new Promise((res) => {
    try {
      const ch = new MessageChannel();
      ch.port1.onmessage = () => { try { ch.port1.close(); ch.port2.close(); } catch {} res(); };
      ch.port2.postMessage(0);
    } catch { if (typeof setTimeout === 'function') setTimeout(res, 0); else res(); }
  });
  const sleep = async (ms) => {
    const end = Date.now() + ms;
    while (Date.now() < end) await tick();
  };
  const raceTimeout = async (p, ms, makeErr) => {
    let settled = false; let value; let error;
    Promise.resolve(p).then((v) => { settled = true; value = v; },
      (e) => { settled = true; error = e; });
    const end = Date.now() + ms;
    while (!settled && Date.now() < end) await tick();
    if (!settled) throw makeErr();
    if (error) throw error;
    return value;
  };

  // ---- send-context capture (node_id / capabilities / timezone) ----
  const CTX_KEY = '__abMuseSendCtx';
  const loadCtx = () => {
    if (window.__abMuseCtx) return window.__abMuseCtx;
    let ctx = {};
    try { ctx = JSON.parse(localStorage.getItem(CTX_KEY) || '{}') || {}; } catch { ctx = {}; }
    window.__abMuseCtx = ctx;
    return ctx;
  };
  const saveCtx = () => {
    try { localStorage.setItem(CTX_KEY, JSON.stringify(window.__abMuseCtx || {})); } catch { /* storage unavailable */ }
  };
  const capture = (name, params, result) => {
    const ctx = loadCtx();
    let changed = false;
    const set = (k, v) => { if (v && JSON.stringify(ctx[k]) !== JSON.stringify(v)) { ctx[k] = v; changed = true; } };
    if (name === 'chat.stream' && params) {
      set('nodeId', str(params.node_id));
      if (Array.isArray(params.capabilities) && params.capabilities.length) set('streamCaps', params.capabilities);
      set('timezone', str(params.timezone));
    }
    if (name === 'node.register') {
      set('nodeId', str(params && params.node_id, result && result.node_id));
    }
    if (name === 'chat.subscribe' && params && Array.isArray(params.capabilities) && params.capabilities.length) {
      set('subscribeCaps', params.capabilities);
    }
    // Attachment shapes are not guessed either: record the page's own upload/attach calls and any
    // chat.stream that carries attachment-ish keys (params slimmed: no binary, strings cut at 200).
    if (params && typeof params === 'object') {
      const keys = Object.keys(params);
      if (/upload|attach|file|media|image/i.test(name) || keys.some((k) => /attach|files|images|uploads/i.test(k))) {
        const slim = JSON.parse(JSON.stringify(params, (k, v) => (typeof v === 'string' && v.length > 200) ? v.slice(0, 200) + '…'
          : (v instanceof Blob || v instanceof ArrayBuffer || ArrayBuffer.isView(v)) ? `<${v.constructor.name} ${v.size || v.byteLength}>` : v) || 'null');
        const samples = Array.isArray(ctx.uploadSamples) ? ctx.uploadSamples : [];
        if (!samples.some((s) => s.name === name && JSON.stringify(s.params) === JSON.stringify(slim))) {
          ctx.uploadSamples = [...samples, { name, params: slim, result: topKeys(result), at: Date.now() }].slice(-8);
          changed = true;
        }
      }
    }
    if (changed) saveCtx();
  };
  const wrapSnapshot = (snap) => {
    if (!snap || typeof snap.sendRequest !== 'function' || snap.__abCtxWrapped) return snap;
    const orig = snap.sendRequest;
    snap.__abCtxWrapped = true;
    snap.sendRequest = async function (name, params, opts) {
      capture(name, params, null);
      const r = await orig.call(this, name, params, opts);
      capture(name, params, r);
      return r;
    };
    return snap;
  };
  // Runtime lookup, multi-candidate (April: still "gateway runtime
  // not found" on a loaded page). Candidates in order: last good
  // runtime, the known early-gateway global, __HATCH_GATEWAY_INIT__,
  // then any hatch/gateway-named window global carrying activeRuntime
  // or getSnapshot (same scan the probe used). A candidate only
  // counts if getSnapshot() yields a sendRequest.
  // v0.3.112 live failure: homepage readyState=complete, globals all
  // present (__hatchEarlyGatewayRuntimeState/__HATCH_GATEWAY_INIT__/
  // __HATCH_GATEWAY_INIT_AT__...) yet no candidate — i.e.
  // activeRuntime was null (idle-released: the runtime exposes
  // isIdle/prepare/retain/retainForDocument and the state a
  // releaseDocument) and __HATCH_GATEWAY_INIT__ is not a plain
  // object carrying a runtime (function-valued globals were skipped
  // by the typeof==='object' checks). So: accept function globals,
  // wake via INIT / prepare / retain when no candidate exists, and
  // retainForDocument once found so idle release stops recurring.
  const runtimeCandidates = () => {
    const out = [];
    const seen = new Set();
    const push = (rt, via) => {
      if (rt && (typeof rt === 'object' || typeof rt === 'function')
        && typeof rt.getSnapshot === 'function' && !seen.has(rt)) {
        seen.add(rt); out.push([rt, via]);
      }
    };
    // Page's CURRENT runtime first: preferring the cached runtime
    // kept sendRequest/event tap on a replaced generation after
    // reconnect/idle-release (stale transcript). Cache is fallback
    // only for when the early-state global was cleared.
    const g = window.__hatchEarlyGatewayRuntimeState;
    if (g) push(g.activeRuntime, '__hatchEarlyGatewayRuntimeState.activeRuntime');
    push(window.__abMuseRuntime, 'cached');
    push(window.__abMuseInitResult, '__HATCH_GATEWAY_INIT__() result');
    if (window.__abMuseInitResult) push(window.__abMuseInitResult.activeRuntime, '__HATCH_GATEWAY_INIT__().activeRuntime');
    const init = window.__HATCH_GATEWAY_INIT__;
    if (init && (typeof init === 'object' || typeof init === 'function')) {
      push(init.activeRuntime, '__HATCH_GATEWAY_INIT__.activeRuntime');
      push(init, '__HATCH_GATEWAY_INIT__');
    }
    try {
      for (const k of Object.keys(window)) {
        if (!/hatch|gateway/i.test(k)) continue;
        let v; try { v = window[k]; } catch { continue; }
        if (!v || (typeof v !== 'object' && typeof v !== 'function')) continue;
        push(v.activeRuntime, k + '.activeRuntime');
        push(v, k);
      }
    } catch { /* window enumeration blocked */ }
    return out;
  };
  const shapeOf = (v) => {
    if (v === null) return 'null';
    if (v === undefined) return 'undefined';
    if (typeof v === 'function') return 'function/' + v.length + ' keys=[' + Object.keys(v).slice(0, 8).join(',') + ']';
    if (typeof v === 'object') return 'object keys=[' + Object.keys(v).slice(0, 12).join(',') + ']';
    return typeof v;
  };
  const diagPage = () => {
    let keys = [];
    try { keys = Object.keys(window).filter((k) => /hatch|gateway/i.test(k)).slice(0, 12); } catch { /* ignore */ }
    const g = window.__hatchEarlyGatewayRuntimeState;
    let diag = 'url=' + location.href +
      ' readyState=' + (typeof document !== 'undefined' ? document.readyState : '?') +
      ' globals=[' + keys.join(',') + ']' +
      ' activeRuntime=' + shapeOf(g ? g.activeRuntime : undefined) +
      // earlyState shape explicitly: April 2026-12-25 21:31 the key
      // was present in globals but no started= was printed, i.e. the
      // state object itself had been cleared (null/undefined) — that
      // had to be inferred. Print it so the next log is unambiguous.
      ' earlyState=' + shapeOf(g) +
      ' INIT=' + shapeOf(window.__HATCH_GATEWAY_INIT__);
    if (g && typeof g === 'object') diag += ' started=' + String(g.started);
    // INIT is a config object (contains token fields): keys only,
    // never values. pageAge distinguishes "still booting" from
    // "runtime never created" (April 2026-12-25 14:42: complete,
    // activeRuntime=undefined, INIT object, 27 wake attempts no-op).
    try { diag += ' pageAgeMs=' + Math.round(performance.now()); } catch { /* ignore */ }
    try { diag += ' visibility=' + document.visibilityState; } catch { /* ignore */ }
    const wake = window.__abMuseWake;
    if (wake) diag += ' wakeAttempts=' + wake.attempts + (wake.lastError ? ' wakeError=' + wake.lastError : '');
    return diag;
  };
  // Wake a released / not-yet-started gateway. Throttled to one
  // attempt per second; every step guarded by typeof so an absent
  // or differently-shaped hook is a no-op, never a guessed RPC.
  const wakeRuntime = async () => {
    const now = Date.now();
    const wake = window.__abMuseWake || (window.__abMuseWake = { attempts: 0, at: 0, lastError: '' });
    if (now - wake.at < 1000) return;
    wake.at = now;
    wake.attempts += 1;
    const attempt = async (label, fn) => {
      try {
        const r = fn();
        const v = r && typeof r.then === 'function'
          ? await raceTimeout(r, 3000, () => new Error('wake attempt timed out')).catch(() => undefined)
          : await r;
        if (v && (typeof v === 'object' || typeof v === 'function')) window.__abMuseInitResult = v;
        return true;
      } catch (e) {
        wake.lastError = label + ': ' + String(e && e.message || e).slice(0, 120);
        return false;
      }
    };
    const init = window.__HATCH_GATEWAY_INIT__;
    if (typeof init === 'function') await attempt('INIT()', () => init());
    const g = window.__hatchEarlyGatewayRuntimeState;
    if (g && typeof g === 'object') {
      for (const m of ['start', 'prepare', 'retain', 'activate']) {
        if (typeof g[m] === 'function') await attempt('state.' + m + '()', () => g[m]());
      }
    }
    // Cached runtime wake must not be nested under the early-state
    // object: when the page clears that global (21:31 log), the
    // cached runtime was never even prepare()d.
    const rt = (g && typeof g === 'object' && g.activeRuntime) || window.__abMuseRuntime;
    if (rt && typeof rt === 'object') {
      if (typeof rt.prepare === 'function') await attempt('runtime.prepare()', () => rt.prepare());
      if (typeof rt.retainForDocument === 'function') await attempt('runtime.retainForDocument()', () => rt.retainForDocument());
      else if (typeof rt.retain === 'function') await attempt('runtime.retain()', () => rt.retain());
    }
  };
  // Is there any in-page hook wakeRuntime() could actually call?
  // INIT config object + no state/runtime hooks = wake is a literal
  // no-op (247 attempts in April's 21:31 log changed nothing).
  const hasWakeHooks = () => {
    if (typeof window.__HATCH_GATEWAY_INIT__ === 'function') return true;
    const g = window.__hatchEarlyGatewayRuntimeState;
    if (g && typeof g === 'object'
      && ['start', 'prepare', 'retain', 'activate'].some((m) => typeof g[m] === 'function')) return true;
    const rt = (g && typeof g === 'object' && g.activeRuntime) || window.__abMuseRuntime;
    return !!(rt && typeof rt === 'object'
      && (typeof rt.prepare === 'function' || typeof rt.retainForDocument === 'function'
        || typeof rt.retain === 'function'));
  };
  // Keep a found runtime alive for this document so the page's idle
  // release does not drop activeRuntime between hub calls.
  const retainRuntime = (rt) => {
    if (!rt || rt.__abRetained) return;
    rt.__abRetained = true;
    try {
      if (typeof rt.retainForDocument === 'function') rt.retainForDocument();
      else if (typeof rt.retain === 'function') window.__abMuseRelease = rt.retain();
    } catch { /* retain is best-effort */ }
  };
  const snapshotNow = () => {
    let lastErr = null;
    for (const [rt, via] of runtimeCandidates()) {
      try {
        if (!rt.__abCtxWrapped) {
          const origGet = rt.getSnapshot;
          rt.__abCtxWrapped = true;
          rt.getSnapshot = function () { return wrapSnapshot(origGet.call(this)); };
        }
        const snap = wrapSnapshot(rt.getSnapshot());
        if (snap && typeof snap.sendRequest === 'function') {
          window.__abMuseRuntime = rt;
          window.__abMuseRuntimeVia = via;
          try { window.__abMuseRuntimeSeenAt = Date.now(); } catch { /* diagnostics only */ }
          retainRuntime(rt);
          if (snap.isConnected === false && typeof snap.ensureLiveConnection === 'function') {
            try { snap.ensureLiveConnection(); } catch { /* sendRequest will surface it */ }
          }
          return snap;
        }
        lastErr = new Error('snapshot has no sendRequest via ' + via);
      } catch (e) { lastErr = e; }
    }
    throw new Error('muse api: gateway runtime not found (' + diagPage() +
      (lastErr ? '; last candidate error: ' + lastErr.message : '; no runtime candidate') +
      '; page not loaded/logged in?)');
  };
  // After a page (re)load / remote-sync navigation the gateway
  // runtime appears seconds later; poll within the op budget instead
  // of failing the first call. 6 s wait + 6 s call (+ one idempotent
  // retry) stays inside the hub's 15 s list/history budget.
  // Runtime unrecoverable in this document: INIT is a config object
  // (not callable) and no wake hook exists, on a long-loaded page.
  // Two observed shapes: (a) 14:42 activeRuntime undefined, hydration
  // never ran (background/discarded-wake load); (b) 21:31 pageAge 7 h
  // hidden, wakeAttempts=247, and the early-state global itself
  // cleared to null/undefined (key in globals, no started= in diag)
  // — the page tore the runtime down and left nothing to wake.
  // (b) missed the old `!!g && activeRuntime===undefined` gate, so
  // no marker, no hub reload, every list burned 6 s polling no-ops.
  // Polling/wake cannot fix either; only a reload reboots the app.
  // Fail fast with the marker so the hub reloads once (60 s
  // cooldown) and retries. Wakeable idle-release (INIT function or
  // state/runtime prepare/start hooks) is excluded by hasWakeHooks.
  const ageOfPage = () => { try { return performance.now(); } catch { return 0; } };
  const earlyState = () => { const init = window.__HATCH_GATEWAY_INIT__; return !!init && typeof init === 'object'; };
  const neverCreated = () => earlyState()
    && typeof document !== 'undefined' && document.readyState === 'complete'
    && ageOfPage() > 8000
    && !hasWakeHooks();
  let nudged = false;
  const nudgePage = () => {
    if (nudged) return; nudged = true;
    // Cheap hydration triggers first: focus/visibility/pageshow.
    try { window.dispatchEvent(new Event('focus')); } catch { /* ignore */ }
    try { document.dispatchEvent(new Event('visibilitychange')); } catch { /* ignore */ }
    try { window.dispatchEvent(new Event('pageshow')); } catch { /* ignore */ }
  };
  const waitSnapshot = async (ms = req.waitMs || 6000) => {
    const t0 = Date.now();
    for (;;) {
      try { return snapshotNow(); } catch (e) {
        nudgePage();
        if (neverCreated()) {
          throw new Error('muse api: gateway runtime not found (runtimeState=never-created; ' + diagPage() + '; hub reload required)');
        }
        // A hidden (background) tab right after a landing never creates the runtime by itself (2026-12-26:
        // every landing stayed never-created until the hub's debugger boot); polling 6 s here only delays
        // that boot. Same marker, so the hub boots immediately instead of waiting the op budget.
        // ...but only when no runtime has been seen for 10 s: right after a hub boot the app rebuilds its
        // runtime object for a second or two (2026-12-26 12:10: probe ok -> detach -> "not found" 4 s later ->
        // a second boot the extension refused on cooldown); that transient is polled out, not booted.
        const seenAgo = window.__abMuseRuntimeSeenAt ? Date.now() - window.__abMuseRuntimeSeenAt : Infinity;
        if (document.visibilityState === 'hidden' && ageOfPage() > 1500 && seenAgo > 10000 && earlyState() && !hasWakeHooks()) {
          throw new Error('muse api: gateway runtime not found (runtimeState=never-created; ' + diagPage() + '; hidden tab, hub boot required)');
        }
        if (Date.now() - t0 >= ms) throw e;
        // Idle-released runtime will not reappear by polling alone:
        // actively wake it (INIT / prepare / retain, throttled).
        await wakeRuntime().catch(() => { /* diag carries the error */ });
        try { return snapshotNow(); } catch { /* keep waiting */ }
        if (Date.now() - t0 >= ms) throw e;
        await sleep(250);
      }
    }
  };
  const store = () => {
    const s = window.__hatch_store__;
    return s && typeof s.getState === 'function' ? s.getState() : null;
  };
  // Event tap: subscribe once per page, keep a small ring + last delta
  // per session so signature/activity reflect pushes, not just polls.
  const tapEvents = (snap) => {
    if (!snap || typeof snap.onEvent !== 'function') return;
    // Snapshot-identity-aware: the gateway runtime/snapshot is
    // replaced on reconnect/idle-release, and a once-per-page tap
    // then listens to a dead generation forever (activity/signature
    // stop moving; April 2026-12-25 stale transcript). Re-subscribe
    // on the new snapshot, preserving the delta ring.
    if (window.__abMuseTap && window.__abMuseTap.snap === snap) return;
    const prev = window.__abMuseTap || {};
    window.__abMuseTap = {
      snap, ring: prev.ring || [], lastDelta: prev.lastDelta || {},
      sessionsAt: prev.sessionsAt || 0, approvalsAt: prev.approvalsAt || 0,
      activityAt: prev.activityAt || 0,
    };
    const tap = window.__abMuseTap;
    const on = (name, fn) => { try { snap.onEvent(name, fn); } catch { /* event name may not exist */ } };
    on('delta.presentation', (p) => {
      const sid = p && (p.session_id || (p.chat_context && p.chat_context.chat_id));
      if (sid) tap.lastDelta[sid] = { seq: p.seq || 0, id: p.message_id || p.id || '', at: Date.now() };
      tap.ring.push({ name: 'delta.presentation', at: Date.now() });
      if (tap.ring.length > 50) tap.ring.shift();
    });
    on('sessions.updated', () => { tap.sessionsAt = Date.now(); });
    on('approvals.snapshot', () => { tap.approvalsAt = Date.now(); });
    on('activity.updated', () => { tap.activityAt = Date.now(); });
  };
  // A sendRequest promise can hang forever while the gateway is
  // reconnecting (April 2026-12-25: page's own sessions.list fine,
  // hub list eval burned the whole 15 s budget). Bound every call;
  // idempotent reads retry once on a fresh snapshot. Writes never
  // retry (chat.stream could double-send) but still time out.
  const IDEMPOTENT = /^(sessions\.list|sessions\.get|chat\.history)$/;
  const callOnce = async (name, params, timeoutMs) => {
    const snap = await waitSnapshot();
    // State decides the wait (2026-12-28): "error" has given up - fail at once, the hub reloads on the marker;
    // "connecting" gets one short attempt - the hub waits for the client briefly or reloads. Checked here, after
    // waitSnapshot(), because during an error<->connecting flap the runtime object is replaced and a snapshot
    // read before this throws transiently (10:25/10:38: the pre-check was skipped and the op waited 15 s).
    const st = str(snap.connectionState);
    if (st === 'error') {
      throw new Error(`muse api: ${name} failed fast (connectionState=error isConnected=${String(snap.isConnected)}; gateway gave up, hub reload required)`);
    }
    if (st === 'connecting') timeoutMs = Math.min(timeoutMs, 3000);
    tapEvents(snap);
    // expectedGatewayTargetKey: the page passes it; mirror when known.
    const opts = {};
    const g = window.__hatchEarlyGatewayRuntimeState;
    if (g && g.activeTargetKey) opts.expectedGatewayTargetKey = g.activeTargetKey;
    const p = snap.sendRequest(name, params, opts);
    return raceTimeout(p, timeoutMs, () => new Error(
      `muse api: ${name} timed out after ${timeoutMs}ms ` +
      `(connectionState=${str(snap.connectionState) || '?'} isConnected=${String(snap.isConnected)}; gateway reconnecting?)`));
  };
  // A gave-up or still-connecting gateway never gets the idempotent retry: it would only wait again.
  const call = async (name, params) => {
    const timeoutMs = req.callTimeoutMs || 6000;
    try {
      return await callOnce(name, params, timeoutMs);
    } catch (e) {
      const m = String(e && e.message || e);
      if (/failed fast/.test(m) || /connectionState=connecting/.test(m)) throw e;
      if (!IDEMPOTENT.test(name) || !/timed out/.test(m)) throw e;
      // Fresh snapshot + wake: the hung promise belonged to a dead
      // connection generation.
      try { const s = snapshotNow(); if (typeof s.ensureLiveConnection === 'function') s.ensureLiveConnection(); } catch { /* retry surfaces it */ }
      return callOnce(name, params, timeoutMs);
    }
  };
  const findArray = (v, keys) => {
    if (Array.isArray(v)) return v;
    if (!v || typeof v !== 'object') return null;
    for (const k of keys) if (Array.isArray(v[k])) return v[k];
    for (const k of Object.keys(v)) {
      const inner = v[k];
      if (inner && typeof inner === 'object' && !Array.isArray(inner)) {
        for (const k2 of keys) if (Array.isArray(inner[k2])) return inner[k2];
      }
    }
    return null;
  };
  const listSessions = async () => {
    // view enum value unobserved (string(8)); omit rather than guess.
    const r = await call('sessions.list', { include_peer_sidechats: true });
    const arr = findArray(r, ['sessions', 'items', 'chats', 'threads', 'data', 'results']);
    if (!arr) throw new Error(`muse api: sessions.list shape unrecognised (top keys: ${topKeys(r)})`);
    const sessions = [];
    for (const s of arr) {
      if (!s || typeof s !== 'object') continue;
      const id = str(s.session_id, s.id, s.chat_id, s.thread_id, s.root_agent_id);
      if (!id) continue;
      sessions.push({
        id,
        title: str(s.title, s.name, s.display_name, s.thread_title),
        status: str(s.status),
        isPrimary: !!s.is_primary,
        isThread: !!s.is_thread,
        pinned: !!s.pinned,
        unreadCount: typeof s.unread_count === 'number' ? s.unread_count : 0,
        canSend: s.can_send_messages !== false,
        updatedAtMs: s.updated_at_ms || s.last_activity_at_ms || s.activity_at_ms || s.updatedAtMs || null,
        archived: !!(s.archived || s.archived_at_ms || s.archivedAt),
      });
    }
    if (!sessions.length && arr.length) {
      throw new Error(`muse api: sessions.list entries have no id field (entry keys: ${topKeys(arr[0])})`);
    }
    return sessions;
  };
  // Main chat has a real session_id too (is_primary in sessions.list);
  // the page always passes session_id to chat.history / chat.stream.
  const primarySessionId = async () => {
    const sessions = await listSessions();
    const primary = sessions.find((s) => s.isPrimary) || sessions.find((s) => !s.isThread);
    if (!primary) throw new Error('muse api: sessions.list has no primary (Main) session');
    return primary.id;
  };
  // Only an explicit Main scope may resolve the page's primary session.
  // Missing side-thread ids must fail closed rather than silently write Main.
  const writeSessionId = async (req, op) => {
    const sessionId = str(req.sessionId);
    if (sessionId) return sessionId;
    if (req.main === true) return primarySessionId();
    throw new Error(`muse api: ${op} needs sessionId (or explicit main:true)`);
  };
  // Session the page itself shows (store activity, else /thread/<id>).
  const pageSessionId = (st) => {
    const fromStore = str(st && st.activity && st.activity.currentChatSessionId);
    if (fromStore) return fromStore;
    const m = /\/thread\/([A-Za-z0-9_-]+)/.exec(location.pathname || '');
    return m ? m[1] : '';
  };
  // Activity for ONE addressed session (PR #14 / issue #13 #7).
  // req.sessionId = bound side thread; req.main = bound Main chat
  // (real session_id is page-side only, so Main is addressed by
  // marker — without it the page's side chat leaked into Main).
  // Neither = the page's own session.
  // Exact only when the page shows the addressed session: store
  // isStreaming/pendingSend/pending-approvals describe the PAGE's
  // chat, never another. For a session the page is not showing,
  // the only own signal is its delta.presentation tap: a recent
  // delta proves busy (known), but NO delta proves nothing — that
  // is known=false (unknown), never idle, so completion logic
  // cannot count it as quiet. Approvals never leak across chats.
  const activityOf = () => {
    const st = store() || {};
    const chat = st.chat || {};
    const act = st.activity || {};
    const currentSessionId = pageSessionId(st);
    const routeKey = str(act.currentChatRouteKey);
    const onThreadPage = /\/thread\//.test(location.pathname || '');
    const addressed = str(req.sessionId);
    const exact = addressed ? addressed === currentSessionId
      : req.main ? !onThreadPage
      : true;
    if (!exact) {
      const tap = window.__abMuseTap;
      const d = addressed && tap && tap.lastDelta ? tap.lastDelta[addressed] : null;
      const since = d ? Date.now() - d.at : null;
      const streaming = !!d && since < 15000;
      return {
        busy: streaming,
        known: streaming,
        text: streaming ? 'streaming' : '',
        awaiting: '',
        pendingApprovals: 0,
        currentSessionId,
        currentRouteKey: routeKey,
        sessionScoped: true,
        lastDeltaMs: since,
      };
    }
    const pending = act.snapshotPendingApprovalsById && typeof act.snapshotPendingApprovalsById === 'object'
      ? Object.keys(act.snapshotPendingApprovalsById).length : 0;
    const busy = !!(chat.isStreaming || chat.isExpectingBotResponse || (st.composer && st.composer.pendingSend));
    return {
      busy,
      // No store at all (page rebooting): empty activity is
      // unknown, not a proven idle.
      known: !!(st.chat || st.activity),
      text: str(act.agentActivityText, act.agentActivityCode),
      awaiting: pending > 0 ? 'approval' : '',
      pendingApprovals: pending,
      currentSessionId,
      currentRouteKey: routeKey,
      // Diagnostics: the gateway link as the page sees it (console 标签页表).
      connectionState: str((snapshotNow() || {}).connectionState),
      connected: (snap0 => snap0 && typeof snap0.isConnected === 'boolean' ? snap0.isConnected : null)(snapshotNow()),
    };
  };
  const sigOf = () => {
    const st = store() || {};
    const chat = st.chat || {};
    const ids = Array.isArray(chat.messageIds) ? chat.messageIds : [];
    const tap = window.__abMuseTap;
    const deltas = tap ? Object.values(tap.lastDelta).map((d) => `${d.id}:${d.seq}`).join(',') : '';
    // `r2|` = chat_events -> messages mapping revision. The hub's `unchanged` shortcut compares this
    // signature with the one a transcript was built under: bump it whenever the mapping changes, or
    // rows built by the old mapping (2026-12-26: raw [[hatch_widget]] tokens, split selector rows)
    // stay cached on both sides until the thread gets a new message.
    return `r2|${ids.length}|${ids[ids.length - 1] || ''}|${chat.isStreaming ? 1 : 0}|${deltas}`;
  };
  // Choice options live inside the presentation/widget payload
  // (data.widget.options / data.options / elements[].options ...),
  // entries as strings or {label|text|title|value}. Extract labels
  // verbatim — clicking sends the option text via chat.stream
  // (decide), exactly what the page's own selector does.
  const optionLabels = (arr) => {
    // Single-option quick replies are real choice cards too
    // (April 2026-12-25 dashed “来一轮性能优化” selector): requiring
    // >=2 dropped the whole card even when the text synced.
    if (!Array.isArray(arr) || arr.length < 1 || arr.length > 8) return null;
    const labels = [];
    for (const o of arr) {
      const label = typeof o === 'string' ? o
        : o && typeof o === 'object' ? str(o.label, o.text, o.title, o.value, o.name) : '';
      if (!label || label.length > 200) return null;
      labels.push(label);
    }
    return new Set(labels).size === labels.length ? labels : null;
  };
  const findOptions = (root) => {
    const seen = new Set();
    const walk = (v, depth) => {
      if (!v || typeof v !== 'object' || depth > 6 || seen.has(v)) return null;
      seen.add(v);
      if (!Array.isArray(v)) {
        for (const k of ['options', 'choices', 'buttons']) {
          const labels = optionLabels(v[k]);
          if (labels) return labels;
        }
      }
      for (const val of Object.values(v)) {
        const found = walk(val, depth + 1);
        if (found) return found;
      }
      return null;
    };
    return walk(root, 0);
  };
  const findSelected = (root) => {
    const seen = new Set();
    const walk = (v, depth) => {
      if (!v || typeof v !== 'object' || depth > 6 || seen.has(v)) return '';
      seen.add(v);
      if (!Array.isArray(v)) {
        const sel = str(v.selectedText, v.selected_option, v.selectedOption,
          typeof v.selected === 'string' ? v.selected : '');
        if (sel) return sel;
      }
      for (const val of Object.values(v)) {
        const found = walk(val, depth + 1);
        if (found) return found;
      }
      return '';
    };
    return walk(root, 0);
  };
  const uuid = () => {
    try { if (crypto && typeof crypto.randomUUID === 'function') return crypto.randomUUID(); } catch { /* fall through */ }
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
    });
  };
  // chat.stream: the one confirmed send method, always addressed to
  // an explicit session_id by the callers below. There is no create
  // path: streaming without a session_id may land on Main and cannot
  // be recalled (issue #12 review), so create is closed until its
  // semantics are confirmed on a real account.
  const stream = async (text, sessionId, messageHintId) => {
    const ctx = loadCtx();
    const params = { message: text };
    if (ctx.nodeId) params.node_id = ctx.nodeId;
    const caps = ctx.streamCaps || ctx.subscribeCaps;
    if (Array.isArray(caps) && caps.length) params.capabilities = caps;
    if (sessionId) params.session_id = sessionId;
    let tz = ctx.timezone || '';
    if (!tz) { try { tz = Intl.DateTimeFormat().resolvedOptions().timeZone || ''; } catch { tz = ''; } }
    if (tz) params.timezone = tz;
    // Hub-generated stable hint id (P0-5): one per logical message,
    // reused across hub-side retries of the same request. Fallback
    // only for an older hub that does not pass one.
    params.message_hint_id = str(messageHintId) || uuid();
    let r;
    try {
      r = await call('chat.stream', params);
    } catch (e) {
      const hint = (!ctx.nodeId || !caps)
        ? '（尚未捕获页面自己的 node_id/capabilities；先在 muse 页面里手动发一条消息，扩展会捕获并持久化，之后 hub 发送即可用）'
        : '';
      const msg = String(e && e.message || e);
      // A gateway timeout / queued-before-Noise failure after the
      // request was issued is outcome=unknown (P0-5): it may still
      // land, so the hub must not auto-resend. An explicit gateway
      // rejection (unauthorized, validation) stays rejected. A
      // runtime-not-found failure never issued the request.
      const unknown = /timed out after|before Noise connected|reconnect attempts exhausted/.test(msg)
        && !/runtime not found/.test(msg);
      throw Object.assign(new Error(`muse api: chat.stream failed: ${msg}${hint}`),
        unknown ? { outcome: 'unknown' } : {});
    }
    if (!r || typeof r !== 'object' || !str(r.message_id)) {
      // Answered without a message_id: cannot prove acceptance.
      throw Object.assign(new Error(`muse api: chat.stream result shape unrecognised (top keys: ${topKeys(r)})`),
        { outcome: 'unknown' });
    }
    return {
      messageId: str(r.message_id),
      replyToMessageId: str(r.reply_to_message_id),
      sessionId: str(r.session_id),
      isThread: !!r.is_thread,
      channel: str(r.channel),
      hadNodeId: !!ctx.nodeId,
      hadCaps: !!caps,
    };
  };
  try {
    switch (req.op) {
      case 'ping': {
        const snap = await waitSnapshot();
        tapEvents(snap);
        const ctx = loadCtx();
        return JSON.stringify({
          ok: true,
          connected: snap.isConnected !== false,
          connectionState: str(snap.connectionState),
          hasStore: !!store(),
          url: location.href,
          hasComposer: !!document.querySelector('[data-hatch-composer-root] textarea, [data-testid="chat-input"], textarea, [contenteditable="true"]'),
          hasNodeId: !!ctx.nodeId,
          hasCaps: !!(ctx.streamCaps || ctx.subscribeCaps),
        });
      }
      case 'list':
        return JSON.stringify({ sessions: await listSessions() });
      case 'history': {
        const sessionId = req.sessionId || await primarySessionId();
        const params = { limit: req.limit || 200, session_id: sessionId };
        // transcript_mode enum unobserved (string(8)); omit rather than guess.
        const r = await call('chat.history', params);
        const arr = findArray(r, ['chat_events', 'messages', 'items', 'events', 'history', 'data']);
        if (!arr) throw new Error(`muse api: chat.history shape unrecognised (top keys: ${topKeys(r)})`);
        const messages = [];
        // Preserve chat_events server order verbatim; never sort by
        // ts (adjacent same-minute/missing-ts messages invert).
        for (const m of arr) {
          if (!m || typeof m !== 'object') continue;
          const payload = m.payload && typeof m.payload === 'object' ? m.payload : {};
          const roleRaw = str(m.role, m.author, payload.role);
          const kind = str(m.kind, m.event_name, m.type);
          // chat_events carry no role in the observed skeleton: user
          // events name themselves or have no agent_id (assistant
          // delta.presentation always carries one).
          const role = /user|human/i.test(roleRaw) || /user|human/i.test(kind)
            || (!roleRaw && (m.agent_id === null || m.agent_id === undefined) && !/system|notice/i.test(kind))
            ? 'user' : 'assistant';
          // Widget/presentation events are NOT placeholder cards:
          // April saw a fake widget card whose content does not exist
          // on the page. Real text becomes an ordinary message;
          // empty/placeholder/not-ready, hidden and state-update
          // events are skipped.
          const eventName = str(m.event_name);
          if (/(^|\.)state_updated$|chat\.seen$/.test(eventName)) continue;
          if (/hidden|internal|private/i.test(str(m.visibility))) continue;
          const placeholder = (t) => /交互式内容|无法在此显示|interactive content|cannot be displayed/i.test(t || '');
          let text = m.display_text_ready !== false ? str(m.display_text) : '';
          if (!text || placeholder(text)) {
            text = str(m.fallback_text, m.text, payload.display_text, payload.text,
              typeof m.content === 'string' ? m.content : '');
          }
          if (placeholder(text)) text = '';
          // Attachments live in delta.presentation events as payload.data: {images:[…]} (payload.kind
          // "image") or {file:{…}} (payload.kind "file"), each with label/mime/byte_len/path (sandbox://
          // workspace/…) and variants.original (an https URL only the page's own egress can reach). The
          // bytes come over the gateway (fs.raw / fs.thumbnail → Blob), see op "download" below.
          const data = (payload && payload.data && typeof payload.data === 'object') ? payload.data
            : ((m.data && typeof m.data === 'object') ? m.data : {});
          const images = Array.isArray(data.images) ? data.images : [];
          const file = (data.file && typeof data.file === 'object') ? data.file : null;
          const attachmentOf = (x, kind) => {
            const rel = str(x.path, x.image_path).replace(/^sandbox:\/\//, '');
            const base = rel.split('/').pop();
            const variants = x.variants && typeof x.variants === 'object' ? x.variants : {};
            const label = str(x.label, x.name);
            return {
              name: base || label || (kind === 'file' ? 'file' : 'image'),
              label,
              kind,
              href: str(variants.original, variants.full, variants.thumbnail, x.url, x.image_url) || null,
              thumb: null,
              mime: str(x.mime, x.content_type) || null,
              size: Number.isFinite(x.byte_len) ? x.byte_len : null,
              path: rel || null,
            };
          };
          // User-sent attachments arrive only as inline markers in display_text ("[image:image/png
          // workspace/user/media_library/image/x.png]\n[file:text/markdown workspace/…]"): turn them into
          // attachments too (bytes via the same fs.raw path), and strip the markers from the text.
          const MARK = /\[(image|file|video|audio):([^\]\s]+)\s+([^\]]+)\]/g;
          const inline = [];
          text = text.replace(MARK, (_, kind, mime, path) => { inline.push(attachmentOf({ path: path.trim(), mime: mime.trim(), label: '' }, kind === 'image' ? 'image' : 'file')); return ''; }).replace(/^[ \t]+\n|[ \t]+\n/g, '\n').trim();
          const options = findOptions(m.data) || findOptions(m.widget) || findOptions(payload);
          if (!text && options) {
            text = str(m.title, m.data && (m.data.title || m.data.question || m.data.prompt),
              m.widget && (m.widget.title || m.widget.question));
          }
          if (!text && !images.length && !file && !options) continue;
          const selected = options ? (findSelected(m.data) || findSelected(m.widget) || findSelected(payload)) : '';
          messages.push({
            id: str(m.message_id, m.id),
            role,
            widgetId: str(m.widget_id, m.widget && m.widget.id, m.widget && m.widget.widget_id,
              m.data && m.data.widget_id, m.data && m.data.widget && (m.data.widget.widget_id || m.data.widget.id), payload.widget_id),
            text,
            kind: '',
            approval: options ? {
              kind: 'choice',
              messageId: str(m.message_id, m.id),
              summary: text,
              options,
              selected: selected && options.includes(selected) ? selected : null,
              yesOption: options[0],
              noOption: options[options.length - 1],
            } : null,
            ts: m.occurred_at_ms || m.created_at_ms || m.timestamp_ms || m.ts_ms || null,
            attachments: [
              ...images.map((im) => attachmentOf(im, 'image')),
              ...(file ? [attachmentOf(file, 'file')] : []),
              ...inline,
            ],
          });
        }
        // muse embeds a widget INSIDE the text as an anchor token `[[hatch_widget:<id>]]`
        // (2026-12-26 live: a reply ended with it) and ships the widget/selector as the NEXT
        // chat event. Attach that event's options to the text message — one row, text + card,
        // like the page — and never show the raw token (it is muse's placeholder, not ours).
        const ANCHOR = /\[\[hatch_widget:([^\]]*)\]\]/g;
        const stripAnchor = (t) => (t || '').replace(ANCHOR, '').replace(/[ \t]+\n/g, '\n').trim();
        const body_ = (m) => (m.text || '').trim();
        for (let i = 0; i < messages.length; i++) {
          const m = messages[i];
          if (!/\[\[hatch_widget:/.test(m.text || '')) continue;
          let anchorId = '';
          m.text = m.text.replace(ANCHOR, (_, id) => { anchorId = anchorId || id; return ''; }).replace(/[ \t]+\n/g, '\n').trimEnd();
          if (m.approval || m.role === 'user') continue;
          for (let j = i + 1; j < Math.min(messages.length, i + 3); j++) {
            const c = messages[j];
            if (c.role !== m.role) break;
            if (!c.approval) { if (body_(c)) break; continue; }
            if (anchorId && c.widgetId && c.widgetId !== anchorId) continue;
            m.approval = c.approval;
            // muse repeats the whole message as the widget's title/question: that is not a card
            // caption. Keep a caption only when it is a short question of the card's own.
            const cap = stripAnchor(m.approval.summary || c.text);
            const body = body_(m);
            m.approval.summary = (cap && cap !== body && !body.startsWith(cap) && cap.length <= 160) ? cap : '';
            // The card event carries only the question/title: fold it in. A card with substantial
            // text of its own stays as its own row (text + card).
            const own = stripAnchor(c.text);
            if (!own || own === cap || own === body || body.startsWith(own) || own.length <= 80) messages.splice(j, 1);
            break;
          }
        }
        // A card built elsewhere (standalone selector event) must not show the token either.
        for (const m of messages) if (m.approval) {
          m.approval.summary = stripAnchor(m.approval.summary);
          if (m.approval.summary && m.approval.summary === body_(m)) m.approval.summary = ''; // caption == message text: no caption
        }
        const hasMore = !!(r && (r.has_more || r.hasMore || r.has_older));
        return JSON.stringify({ messages, hasMore, sessionId });
      }
      case 'download': {
        // Sandbox file bytes over the gateway: fs.thumbnail (≤600 KB jpeg preview) or fs.raw (the file),
        // both answer a Blob. variants.original is not fetchable from outside the page's egress (TLS closed
        // for every non-page client on this network, 2026-12-26), so the hub relays the bytes instead.
        const rel = String(req.path || '').replace(/^sandbox:\/\//, '');
        if (!/^workspace\/[^\0]+$/.test(rel)) throw new Error('muse api: download path must be workspace/…');
        const method = req.mode === 'thumb' ? 'fs.thumbnail' : 'fs.raw';
        const r = await callOnce(method, { path: rel }, 30000);
        if (!(r instanceof Blob)) throw new Error(`muse api: ${method} returned ${shapeOf(r)}`);
        if (r.size > 16 * 1024 * 1024) throw new Error(`muse api: ${method} ${r.size} bytes exceeds the 16 MiB relay limit`);
        const buf = new Uint8Array(await r.arrayBuffer());
        let bin = '';
        for (let i = 0; i < buf.length; i += 0x8000) bin += String.fromCharCode.apply(null, buf.subarray(i, i + 0x8000));
        return JSON.stringify({ ok: true, name: req.name || rel.split('/').pop(), mime: r.type || 'application/octet-stream', size: r.size, b64: btoa(bin) });
      }
      case 'activity':
        // Tolerant: during a page reboot the runtime may be missing;
        // store activity (or empty) still answers instead of erroring
        // every poll behind the navigation.
        try { tapEvents(snapshotNow()); } catch { wakeRuntime().catch(() => {}); /* wake for next call */ }
        return JSON.stringify(activityOf());
      case 'probe': {
        try { tapEvents(snapshotNow()); } catch { wakeRuntime().catch(() => {}); /* wake for next call */ }
        const st = store() || {};
        const titles = (st.chat && st.chat.threadTitlesBySession) || {};
        return JSON.stringify({
          url: location.href,
          activity: activityOf(),
          sig: sigOf(),
          titles,
        });
      }
      case 'send': {
        const text = str(req.text);
        if (!text.trim()) throw new Error('muse api: send text is empty（附件发送方法未确认，muse 暂不支持只发附件）');
        const sessionId = await writeSessionId(req, 'send');
        return JSON.stringify(await stream(text, sessionId, req.messageHintId));
      }
      case 'create':
        // Closed before any gateway call: nothing is sent anywhere.
        throw new Error('muse api: 新建会话已关闭（新建语义未确认，无 session_id 发送可能误发到 Main chat 且不可撤回）；请在 muse 页面新建');
      case 'decide': {
        // Observed widget-option flow: chat.stream with the option text
        // (+ widgets.state.set for widget state). Without widget ids we
        // send the option text exactly as the composer path did.
        const text = str(req.text);
        if (!text.trim()) throw new Error('muse api: decide option is empty');
        const sessionId = await writeSessionId(req, 'decide');
        return JSON.stringify(await stream(text, sessionId, req.messageHintId));
      }
      case 'stop': {
        // Page bundle: chat.cancel {session_id} → {cancelled}; the page calls it before deleting a side
        // chat and for its own stop button. No `method` echo.
        const sessionId = await writeSessionId(req, 'stop');
        const r = await call('chat.cancel', { session_id: sessionId });
        return JSON.stringify({ ok: true, cancelled: !(r && typeof r === 'object' && r.cancelled === false) });
      }
      case 'rename': {
        // Page bundle (2026-12-26): session.rename {session_id, title} → {ok, error}; no `method` echo
        // (unlike delete/archive/pin). "not available on this VM" comes back as ok:false + error.
        const sessionId = str(req.sessionId); const title = str(req.title).trim();
        if (!sessionId || !title) throw new Error('muse api: rename needs sessionId and title');
        const r = await call('session.rename', { session_id: sessionId, title });
        if (!r || typeof r !== 'object' || r.ok === false) throw new Error(`muse api: session.rename 未确认（result: ${JSON.stringify(r || null).slice(0, 200)}）`);
        return JSON.stringify({ ok: true, sessionId, title });
      }
      case 'archive':
      case 'unarchive': {
        // Page bundle: session.archive {method:"/api/session/archive", session_id} / session.unarchive
        // {method:"/api/session/unarchive", session_id}; the page awaits the call and treats a throw
        // (e.g. code voice_call_active) as the failure.
        const sessionId = str(req.sessionId);
        if (!sessionId) throw new Error(`muse api: ${req.op} needs sessionId`);
        const verb = req.op === 'archive' ? 'archive' : 'unarchive';
        const r = await call(`session.${verb}`, { method: `/api/session/${verb}`, session_id: sessionId });
        if (r && typeof r === 'object' && r.ok === false) throw new Error(`muse api: session.${verb} 未确认（${JSON.stringify(r).slice(0, 200)}）`);
        return JSON.stringify({ ok: true, sessionId, archived: verb === 'archive' });
      }
      case 'delete': {
        const sessionId = str(req.sessionId);
        if (!sessionId) throw new Error('muse api: delete needs sessionId');
        // The page's own delete (2026-12-26 bundle): cancel an active run first, then
        // session.delete {method:"/api/session/delete", session_id} — without the `method` echo the
        // gateway answers "`method` must be `/api/session/delete`" (what the hub showed until v0.3.160).
        try { await call('chat.cancel', { session_id: sessionId }); } catch { /* nothing running */ }
        const r = await call('session.delete', { method: '/api/session/delete', session_id: sessionId });
        const ok = !!r && typeof r === 'object' && (r.deleted === true || r.ok === true);
        if (!ok) {
          throw new Error(`muse api: session.delete 未确认删除（result: ${typeof r === 'object' && r ? JSON.stringify(r).slice(0, 200) : String(r)}）`);
        }
        return JSON.stringify({ deleted: true, sessionId: str(r.session_id, sessionId) });
      }
      default:
        throw new Error(`muse api: unknown op ${req.op}`);
    }
  } catch (e) {
    // Write outcome (P0-5): explicit tag from stream(), else a write
    // op whose gateway call timed out after being issued is unknown;
    // everything else that answered is a rejection.
    const msg = String(e && e.message || e);
    const write = ['send', 'decide', 'stop', 'rename', 'archive', 'unarchive', 'delete'].includes(req.op);
    const outcome = (e && e.outcome)
      || (write && (/timed out after|before Noise connected|reconnect attempts exhausted/.test(msg))
        && !/runtime not found/.test(msg) ? 'unknown' : 'rejected');
    return JSON.stringify({ error: msg, outcome });
  }
})()
