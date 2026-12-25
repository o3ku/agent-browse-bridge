// muse RPC-object locate probe, MAIN world, document_start.
//
// Purpose: find where muse.ai keeps its Noise RPC client so the hub
// can borrow the page's own connection (call page JS) instead of DOM
// scraping. Registered as a document_start content script only while
// the probe toggle is on (default off), so the WebSocket constructor
// hook is installed before any page script runs — a late eval cannot
// do this, the connection already exists by then.
//
// Records structure only: host/path + query parameter NAMES (never
// values — the noise URL carries auth_token), stack frames reduced to
// function name + file basename:line (query strings stripped), data
// type/byte length. No message bodies, no tokens.
//
// Phase 2 (v0.3.104): April's phase-1 log located the page globals
// __hatch_store__ (zustand), __HATCH_GATEWAY_INIT__,
// __hatchEarlyGatewayRuntimeState and __HATCH_GATEWAY_QUERY_QUEUE__.
// This phase dumps their STRUCTURE (key names / types / function
// names+arity / array+map sizes; string values only as lengths,
// sensitive keys only as types — never bodies or token values) and
// subscribes to the store, reporting which top-level keys change
// when the user switches chats / sends. That identifies the session
// list, current session, send action and status fields so the next
// step can call page actions directly and delete the muse DOM
// adapter. Lines are prefixed "[store]".
//
// Phase 3 (v0.3.105): April's phase-2 log showed the store is pure
// state (fns(0)): composer/chat/activity slices, no actions, and
// chat.messageIds/messagesById/threadTitlesBySession were EMPTY at
// dump time, so the message object shape is still unknown and the
// read path cannot be implemented safely yet. Write path is not in
// the store at all. This phase digs: descriptors map contents
// (request method names + params keys + resultMode — the gateway
// query catalogue), activeRuntime.getSnapshot() skeleton, and a
// POPULATED chat sample (first message skeleton, titles map) once
// messages actually load / on subscribe changes. Id-like object
// keys (uuid/long hex) are redacted to ":id" everywhere.
//
// Phase 4 (v0.3.106): April's phase-3 log found the write entry —
// activeRuntime.getSnapshot() carries sendRequest anon/3, onEvent
// anon/2, onClientInvoke anon/2, ensureLiveConnection, isConnected,
// connectionState — and descriptors holds only onboarding.pages.start
// + chat.history. But the send method name / params shape are still
// unknown and chat stayed empty (no populated sample). This phase
// wraps sendRequest/onEvent/onClientInvoke transparently (in place
// on the snapshot object, plus getSnapshot/subscribe interception
// on activeRuntime so re-fetched snapshots are wrapped too, plus a
// poll in case the runtime object is replaced) and records each
// call's argument skeleton: method/event name (short enum, the
// point of the probe), params keys, third-arg shape, result shape.
// Callback arguments (onEvent subscriptions) are wrapped so event
// payload shapes are recorded when they fire. Populated sampling
// is loosened: longer poll, shorter throttle, also sampled after
// sendRequest settles and on store changes, plus a periodic
// empty-chat slice-size summary so an empty chat is diagnosable.
//
// Lines go through the same bridge channel as api-probe.js
// ({__abApiProbe:1, line}, "[locate] ..." prefix). Because this runs
// at document_start, the ISOLATED bridge may not be listening yet:
// lines are buffered and flushed on an interval and on the bridge's
// __abLocateFlush post.
(() => {
  const KEY = '__abMuseLocate';
  if (window[KEY] && !window[KEY].stopped) return;
  const state = { stopped: false, stop: null };
  window[KEY] = state;

  const queue = [];
  let flushed = 0;
  const post = (line) => {
    try { window.postMessage({ __abApiProbe: 1, line }, location.origin); } catch { /* teardown */ }
  };
  const report = (line) => {
    if (state.stopped) return;
    const clean = `[locate] ${String(line)}`.slice(0, 460);
    queue.push(clean);
    if (queue.length > 400) queue.shift();
    post(clean);
  };
  const flush = () => { for (const line of queue) post(line); flushed += 1; };
  const flushTimer = setInterval(() => { if (flushed < 6) flush(); }, 2000);

  const shapeUrl = (raw) => {
    try {
      const u = new URL(String(raw), location.href);
      const names = [...new Set([...u.searchParams.keys()])];
      return u.host + u.pathname + (names.length ? `?${names.join('&')}` : '');
    } catch { return '(bad-url)'; }
  };
  // Stack -> "fn@file.js:12 > fn2@file2.js:34" (no query, no full URLs).
  const stackShape = () => {
    try {
      const lines = String(new Error().stack || '').split('\n').slice(2, 9);
      return lines.map((l) => {
        const m = l.match(/at\s+(?:async\s+)?([^\s(]+)?\s*\(?([^)]*)\)?/);
        if (!m) return '';
        const fn = (m[1] || 'anon').slice(0, 48);
        const loc = (m[2] || '').split('?')[0];
        const file = loc.split('/').pop() || '';
        return `${fn}@${file.slice(0, 64)}`;
      }).filter(Boolean).join(' > ').slice(0, 340);
    } catch { return ''; }
  };
  const dataShape = (data) => {
    if (typeof data === 'string') return `string(${data.length})`;
    if (data instanceof ArrayBuffer) return `bytes(${data.byteLength})`;
    if (typeof Blob !== 'undefined' && data instanceof Blob) return `blob(${data.size})`;
    if (ArrayBuffer.isView && ArrayBuffer.isView(data)) return `bytes(${data.byteLength})`;
    return typeof data;
  };

  // Snapshot globals before page scripts run; diff later to spot the
  // RPC client / store the page publishes (if any).
  const beforeKeys = new Set(Object.getOwnPropertyNames(window));

  const OrigWS = window.WebSocket;
  let WrappedWS = null;
  let wsCount = 0;
  if (typeof OrigWS === 'function') {
    WrappedWS = function (url, protocols) {
      const ws = protocols === undefined ? new OrigWS(url) : new OrigWS(url, protocols);
      try {
        wsCount += 1;
        const n = wsCount;
        const where = shapeUrl(url);
        report(`ws#${n} construct ${where} stack: ${stackShape()}`);
        // Instance feature summary: own + prototype method names.
        try {
          const proto = Object.getPrototypeOf(ws);
          const methods = Object.getOwnPropertyNames(proto).filter((k) => typeof proto[k] === 'function');
          report(`ws#${n} proto methods: ${methods.join(',').slice(0, 200)}`);
        } catch { /* ignore */ }
        let sends = 0;
        const origSend = ws.send.bind(ws);
        ws.send = (data) => {
          sends += 1;
          if (sends <= 5 || sends % 50 === 0) {
            report(`ws#${n} send#${sends} ${dataShape(data)} stack: ${stackShape()}`);
          }
          return origSend(data);
        };
        let msgs = 0;
        ws.addEventListener('message', (event) => {
          msgs += 1;
          if (msgs <= 3) report(`ws#${n} msg#${msgs} ${dataShape(event.data)}`);
        });
        ws.addEventListener('open', () => report(`ws#${n} open ${where}`));
        ws.addEventListener('close', (e) => report(`ws#${n} close code=${e.code}`));
      } catch { /* observation only */ }
      return ws;
    };
    WrappedWS.prototype = OrigWS.prototype;
    for (const k of ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED']) {
      try { WrappedWS[k] = OrigWS[k]; } catch { /* ignore */ }
    }
    window.WebSocket = WrappedWS;
  }

  // fetch hook only to catch who calls auth/check (the credential
  // bootstrap for the noise connection) — stack, not body.
  const origFetch = window.fetch;
  let authStacks = 0;
  const wrappedFetch = function (...args) {
    try {
      const url = String((args[0] && args[0].url) || args[0] || '');
      if (/\/api\/auth\/check/.test(url) && authStacks < 3) {
        authStacks += 1;
        report(`fetch auth/check stack: ${stackShape()}`);
      }
    } catch { /* ignore */ }
    return origFetch.apply(this, args);
  };
  if (typeof origFetch === 'function') window.fetch = wrappedFetch;

  const scanGlobals = (when) => {
    try {
      const added = Object.getOwnPropertyNames(window).filter((k) => !beforeKeys.has(k));
      const interesting = added.filter((k) => /muse|hatch|noise|rpc|chat|store|client|socket|gateway/i.test(k));
      const describe = (k) => {
        try {
          const v = window[k];
          if (v && typeof v === 'object') {
            return `${k}:object{${Object.keys(v).slice(0, 12).join(',')}}`;
          }
          return `${k}:${typeof v}`;
        } catch { return `${k}:?`; }
      };
      report(`globals ${when}: added=${added.length} interesting=[${interesting.slice(0, 10).map(describe).join(' | ').slice(0, 320)}]`);
    } catch { /* ignore */ }
  };
  const scanTimers = [
    setTimeout(() => scanGlobals('load+0s'), 0),
    setTimeout(() => scanGlobals('load+3s'), 3000),
    setTimeout(() => scanGlobals('load+10s'), 10000),
  ];
  if (document.readyState !== 'complete') {
    window.addEventListener('load', () => scanGlobals('window-load'), { once: true });
  }

  // ---- Phase 2: __hatch_store__ / gateway structure dump ----
  const SENSITIVE = /token|secret|password|passwd|authorization|credential|cookie|api[-_]?key|private/i;
  // Object keys that are themselves ids (messagesById, titles map):
  // never print them.
  const ID_KEY = /^[0-9a-f]{8}-[0-9a-f-]{27,}$|^[0-9a-f]{24,}$|^[A-Za-z0-9_-]{32,}$/i;
  const safeKey = (k) => (ID_KEY.test(k) ? ':id' : k);
  const CANDIDATE = /thread|chat|session|conversation|message|send|gateway|rpc|client|socket|current|active|selected|busy|stream|approval|choice|quota|account|composer|draft|unread|title|archive|rename|delete|create|stop|cancel|upload|attach|file|image|model|status|connect/i;
  // Structure-only skeleton: key names, types, function name/arity,
  // container sizes, string lengths. Never a value.
  const skeleton = (v, depth, seen, keyName) => {
    try {
      if (keyName && SENSITIVE.test(keyName)) return typeof v;
      if (v === null) return 'null';
      const t = typeof v;
      if (t === 'string') return `string(${v.length})`;
      if (t === 'function') return `fn:${(v.name || 'anon').slice(0, 40)}/${v.length}`;
      if (t !== 'object') return t;
      if (seen.has(v)) return '<cycle>';
      if (typeof Date !== 'undefined' && v instanceof Date) return 'date';
      if (typeof Promise !== 'undefined' && v instanceof Promise) return 'promise';
      seen.add(v);
      try {
        if (Array.isArray(v)) {
          if (depth <= 0 || v.length === 0) return `array(${v.length})`;
          const parts = [];
          for (const item of v.slice(0, 3)) {
            const s = skeleton(item, depth - 1, seen, '');
            if (!parts.includes(s)) parts.push(s);
          }
          return `array(${v.length})[${parts.join('|').slice(0, 300)}]`;
        }
        if (typeof Map !== 'undefined' && v instanceof Map) {
          if (depth <= 0 || v.size === 0) return `map(${v.size})`;
          const [k, val] = v.entries().next().value;
          return `map(${v.size}){${typeof k}=>${skeleton(val, depth - 1, seen, '')}}`;
        }
        if (typeof Set !== 'undefined' && v instanceof Set) {
          if (depth <= 0 || v.size === 0) return `set(${v.size})`;
          return `set(${v.size})[${skeleton(v.values().next().value, depth - 1, seen, '')}]`;
        }
        const keys = Object.keys(v);
        const ctor = v.constructor && v.constructor.name && v.constructor.name !== 'Object'
          ? `${String(v.constructor.name).slice(0, 32)}` : '';
        if (depth <= 0) {
          return `${ctor}{${keys.slice(0, 24).map(safeKey).join(',')}${keys.length > 24 ? `,+${keys.length - 24}` : ''}}`;
        }
        const body = keys.slice(0, 24)
          .map((k) => `${safeKey(k)}:${skeleton(v[k], depth - 1, seen, k)}`).join(',');
        return `${ctor}{${body}${keys.length > 24 ? `,+${keys.length - 24}` : ''}}`;
      } finally { seen.delete(v); }
    } catch { return '?'; }
  };
  const skel = (v, depth, keyName) => skeleton(v, depth, new Set(), keyName || '');
  // Long skeletons split into numbered chunks (log entry cap ~500).
  const reportChunked = (prefix, text) => {
    const s = String(text);
    if (prefix.length + s.length <= 430) { report(`${prefix}${s}`); return; }
    const parts = [];
    for (let i = 0; i < s.length; i += 340) parts.push(s.slice(i, i + 340));
    parts.forEach((p, i) => report(`${prefix}(${i + 1}/${parts.length}) ${p}`));
  };
  // Walk collecting function paths + candidate paths (bounded).
  const walk = (v, path, depth, out, seen) => {
    if (!v || typeof v !== 'object' || depth < 0 || out.visited > 3000) return;
    if (seen.has(v)) return;
    seen.add(v);
    out.visited += 1;
    try {
      const entries = Array.isArray(v)
        ? v.slice(0, 3).map((item) => ['[]', item])
        : (typeof Map !== 'undefined' && v instanceof Map)
          ? [...v.entries()].slice(0, 3).map(([, val]) => ['<map>', val])
          : Object.keys(v).slice(0, 60).map((k) => [k, v[k]]);
      for (const [k, val] of entries) {
        const p = k === '[]' || k === '<map>' ? `${path}${k}` : `${path}.${safeKey(k)}`;
        if (typeof val === 'function') {
          out.fns.push(`${p}=fn:${(val.name || 'anon').slice(0, 40)}/${val.length}`);
        }
        if (CANDIDATE.test(k)) out.cands.push(`${p}:${skel(val, 1, k)}`);
        if (val && typeof val === 'object') walk(val, p, depth - 1, out, seen);
      }
    } catch { /* getters may throw; structure only */ }
    seen.delete(v);
  };
  const reportWalk = (label, v, path) => {
    const out = { fns: [], cands: [], visited: 0 };
    walk(v, path, 4, out, new Set());
    reportChunked(`[store] ${label} fns(${out.fns.length}): `, out.fns.slice(0, 120).join(' '));
    reportChunked(`[store] ${label} cand(${out.cands.length}): `, out.cands.slice(0, 120).join(' '));
  };

  // ---- Phase 3: gateway descriptors / getSnapshot / populated chat ----
  // Short enum-ish strings (method names, resultMode) are the point
  // of this probe and carry no user data; anything else is length.
  const enumStr = (v) => (typeof v === 'string' && /^[a-z][a-z0-9_.\/-]{0,60}$/i.test(v)
    ? v : skel(v, 0, ''));
  const dumpGateway = () => {
    try {
      const g = window.__hatchEarlyGatewayRuntimeState;
      if (!g || typeof g !== 'object') return;
      const desc = g.descriptors;
      if (desc && typeof desc === 'object') {
        const entries = (typeof Map !== 'undefined' && desc instanceof Map)
          ? [...desc.values()] : Object.values(desc);
        report(`[store] descriptors count=${entries.length}`);
        entries.slice(0, 40).forEach((d, i) => {
          try {
            const req = (d && d.request) || {};
            const params = req.params && typeof req.params === 'object'
              ? Object.keys(req.params).map(safeKey).join(',') : skel(req.params, 0, '');
            reportChunked(`[store] desc[${i}] `, [
              `method=${enumStr(req.method)}`,
              `paramsKeys=[${params.slice(0, 160)}]`,
              `resultMode=${enumStr(req.resultMode)}`,
              `version=${skel(d && d.version, 0, '')}`,
              `queryKey=${skel(d && d.queryKey, 2, '')}`,
              `clientParams=${skel(req.clientParams, 2, '')}`,
              `dependencyKeys=[${d && d.dependency && typeof d.dependency === 'object' ? Object.keys(d.dependency).join(',').slice(0, 120) : ''}]`,
              `clientPreloads=${skel(d && d.clientPreloads, 1, '')}`,
              `staleTimeMs=${skel(d && d.staleTimeMs, 0, '')}`,
              `descKeys=[${d && typeof d === 'object' ? Object.keys(d).join(',').slice(0, 160) : ''}]`,
            ].join(' '));
          } catch { /* ignore */ }
        });
      }
      const rt = g.activeRuntime;
      if (rt && typeof rt === 'object') {
        reportChunked('[store] activeRuntime ownKeys: ', Object.keys(rt).map(safeKey).join(','));
        if (typeof rt.getSnapshot === 'function') {
          try {
            const snap = rt.getSnapshot();
            reportChunked('[store] activeRuntime.getSnapshot()=', skel(snap, 4, ''));
            if (snap && typeof snap === 'object') reportWalk('getSnapshot', snap, 'snapshot');
          } catch (e) {
            report(`[store] activeRuntime.getSnapshot() threw ${String(e && e.name || 'error').slice(0, 40)}`);
          }
        }
      }
    } catch { /* ignore */ }
  };

  let populatedDumps = 0;
  let lastPopulatedAt = 0;
  const dumpPopulated = (reason) => {
    try {
      if (populatedDumps >= 10 || Date.now() - lastPopulatedAt < 5000) return false;
      const store = window.__hatch_store__;
      if (!store || typeof store.getState !== 'function') return false;
      const st = store.getState() || {};
      const chat = st.chat || {};
      const ids = Array.isArray(chat.messageIds) ? chat.messageIds : [];
      const byId = chat.messagesById && typeof chat.messagesById === 'object' ? chat.messagesById : {};
      const titles = chat.threadTitlesBySession && typeof chat.threadTitlesBySession === 'object'
        ? chat.threadTitlesBySession : {};
      if (!ids.length && !Object.keys(byId).length && !Object.keys(titles).length) return false;
      populatedDumps += 1;
      lastPopulatedAt = Date.now();
      report(`[store] populated(${reason}) messageIds=${ids.length} messagesById=${Object.keys(byId).length} titles=${Object.keys(titles).length}`);
      reportChunked('[store] populated chat keys: ', Object.keys(chat).map(safeKey).join(','));
      if (st.activity && typeof st.activity === 'object') {
        reportChunked('[store] populated activity keys: ', Object.keys(st.activity).map(safeKey).join(','));
        reportChunked('[store] populated activity=', skel(st.activity, 3, 'activity'));
      }
      const firstId = ids[0] !== undefined ? ids[0] : Object.keys(byId)[0];
      if (firstId !== undefined && byId[firstId]) {
        reportChunked('[store] populated message[0]=', skel(byId[firstId], 5, ''));
        reportWalk('message[0]', byId[firstId], 'message');
      }
      const lastId = ids[ids.length - 1];
      if (lastId !== undefined && lastId !== firstId && byId[lastId]) {
        reportChunked('[store] populated message[last]=', skel(byId[lastId], 4, ''));
      }
      reportChunked('[store] populated threadTitlesBySession=', skel(titles, 2, ''));
      reportChunked('[store] populated chat=', skel(chat, 3, 'chat'));
      if (st.composer) reportChunked('[store] populated composer=', skel(st.composer, 3, 'composer'));
      dumpGateway();
      return true;
    } catch { return false; }
  };

  // ---- Phase 4: wrap snapshot.sendRequest / onEvent / onClientInvoke ----
  // Transparent wrappers: same this/args/return/throw. Records
  // method/event name + argument/result skeletons only.
  const wrappedOriginals = []; // [obj, key, original, wrapper] for stop()
  const callCounts = new Map(); // signature -> count (cap noisy repeats)
  const shouldReportCall = (sig) => {
    const n = (callCounts.get(sig) || 0) + 1;
    callCounts.set(sig, n);
    return n <= 3 || n % 20 === 0 ? n : 0;
  };
  // Phase 5: result skeletons for the read/write methods the adapter
  // depends on are never rate-limited (April's phase-4 paste lost the
  // sessions.list / chat.history results to the cap + paste truncation),
  // and go one level deeper. Still structure only.
  const PRIORITY_RESULT = /^(sessions\.list|chat\.history|chat\.stream|chat\.subscribe|session\.|chats\.|navigation\.subscribe)/;
  const reportResult = (key, name, v) => {
    if (PRIORITY_RESULT.test(name)) {
      const sig = `${key}-result:${name}`;
      const n = (callCounts.get(sig) || 0) + 1;
      callCounts.set(sig, n);
      reportChunked(`[store] ${key} result#${n} name=${name} `, skel(v, 5, ''));
      return;
    }
    const m = shouldReportCall(`${key}-result:${name}`);
    if (m) reportChunked(`[store] ${key} result#${m} name=${name} `, skel(v, 4, ''));
  };
  // Method/event name may be arg0 string, arg0.method, arg0.request.method,
  // arg0.type/name/event. Short enum only; anything else is a length.
  const nameOf = (a) => {
    try {
      if (typeof a === 'string') return enumStr(a);
      if (a && typeof a === 'object') {
        for (const v of [a.method, a.request && a.request.method, a.type, a.name, a.event]) {
          if (typeof v === 'string') return enumStr(v);
        }
      }
    } catch { /* ignore */ }
    return '-';
  };
  const paramsKeysOf = (args) => {
    try {
      const cand = [args[1], args[0] && args[0].params, args[0] && args[0].request && args[0].request.params];
      for (const c of cand) {
        if (c && typeof c === 'object' && !Array.isArray(c)) {
          return Object.keys(c).map(safeKey).join(',').slice(0, 200);
        }
      }
    } catch { /* ignore */ }
    return '';
  };
  const argsShape = (args) => args.slice(0, 4).map((a, i) => `a${i}=${skel(a, 3, '')}`).join(' ');
  const wrapCallback = (label, name, fn) => {
    if (typeof fn !== 'function' || fn.__abProbeWrapped) return fn;
    const wrapped = function (...cbArgs) {
      try {
        const sig = `${label}-cb:${name}:${cbArgs.map((a) => typeof a).join(',')}`;
        const n = shouldReportCall(sig);
        if (n) reportChunked(`[store] ${label} cb#${n} name=${name} `, argsShape(cbArgs));
        // An event may mean messages just landed in the store.
        setTimeout(() => dumpPopulated('event'), 300);
      } catch { /* ignore */ }
      return fn.apply(this, cbArgs);
    };
    wrapped.__abProbeWrapped = true;
    return wrapped;
  };
  const wrapSnapshotFn = (snap, key) => {
    try {
      const orig = snap[key];
      if (typeof orig !== 'function' || orig.__abProbeWrapped) return;
      const wrapped = function (...args) {
        const name = nameOf(args[0]);
        let result;
        try {
          result = orig.apply(this, args.map((a) => (
            typeof a === 'function' ? wrapCallback(key, name, a) : a)));
        } catch (e) {
          try {
            const n = shouldReportCall(`${key}:${name}:throw`);
            if (n) {
              reportChunked(`[store] ${key}#${n} name=${name} paramsKeys=[${paramsKeysOf(args)}] `,
                `${argsShape(args)} threw=${String(e && e.name || 'error').slice(0, 40)}`);
            }
          } catch { /* ignore */ }
          throw e;
        }
        try {
          const sig = `${key}:${name}:${paramsKeysOf(args)}:${args.map((a) => typeof a).join(',')}`;
          const n = PRIORITY_RESULT.test(name)
            ? (() => { const c = (callCounts.get(sig) || 0) + 1; callCounts.set(sig, c); return c; })()
            : shouldReportCall(sig);
          if (n) {
            reportChunked(`[store] ${key}#${n} name=${name} paramsKeys=[${paramsKeysOf(args)}] `,
              `${argsShape(args)} ret=${skel(result, 2, '')}`);
          }
          if (result && typeof result.then === 'function') {
            result.then(
              (v) => {
                try {
                  reportResult(key, name, v);
                  setTimeout(() => dumpPopulated('sendRequest'), 300);
                } catch { /* ignore */ }
              },
              (e) => {
                try {
                  const m = shouldReportCall(`${key}-reject:${name}`);
                  if (m) report(`[store] ${key} reject#${m} name=${name} err=${String(e && e.name || 'error').slice(0, 40)}`);
                } catch { /* ignore */ }
              },
            );
          }
        } catch { /* ignore */ }
        return result;
      };
      wrapped.__abProbeWrapped = true;
      snap[key] = wrapped;
      wrappedOriginals.push([snap, key, orig, wrapped]);
    } catch { /* frozen snapshot etc. */ }
  };
  const wrapSnapshot = (snap) => {
    if (!snap || typeof snap !== 'object') return snap;
    for (const key of ['sendRequest', 'onEvent', 'onClientInvoke']) wrapSnapshotFn(snap, key);
    return snap;
  };
  let hookedRuntime = null;
  let lastHookCheckAt = 0;
  const installGatewayHooks = () => {
    try {
      const g = window.__hatchEarlyGatewayRuntimeState;
      const rt = g && g.activeRuntime;
      if (!rt || typeof rt !== 'object') return false;
      if (rt === hookedRuntime) {
        // Same runtime: snapshot object may have been replaced.
        if (Date.now() - lastHookCheckAt < 5000) return true;
        lastHookCheckAt = Date.now();
        if (typeof rt.getSnapshot === 'function') wrapSnapshot(rt.getSnapshot());
        return true;
      }
      lastHookCheckAt = Date.now();
      hookedRuntime = rt;
      // Intercept future snapshots the page fetches.
      if (typeof rt.getSnapshot === 'function' && !rt.getSnapshot.__abProbeWrapped) {
        const origGet = rt.getSnapshot;
        const wrappedGet = function (...args) { return wrapSnapshot(origGet.apply(this, args)); };
        wrappedGet.__abProbeWrapped = true;
        try {
          rt.getSnapshot = wrappedGet;
          wrappedOriginals.push([rt, 'getSnapshot', origGet, wrappedGet]);
        } catch { /* ignore */ }
      }
      // Intercept snapshots delivered via subscribe callbacks.
      if (typeof rt.subscribe === 'function' && !rt.subscribe.__abProbeWrapped) {
        const origSub = rt.subscribe;
        const wrappedSub = function (...args) {
          return origSub.apply(this, args.map((a) => (typeof a === 'function'
            ? function (...cbArgs) {
              return a.apply(this, cbArgs.map((x) => (
                x && typeof x === 'object' && typeof x.sendRequest === 'function'
                  ? wrapSnapshot(x) : x)));
            }
            : a)));
        };
        wrappedSub.__abProbeWrapped = true;
        try {
          rt.subscribe = wrappedSub;
          wrappedOriginals.push([rt, 'subscribe', origSub, wrappedSub]);
        } catch { /* ignore */ }
      }
      // Wrap the current snapshot in place: if the page already
      // holds this same object, its calls go through the wrappers.
      if (typeof rt.getSnapshot === 'function') wrapSnapshot(rt.getSnapshot());
      report('[store] gateway hooks installed (sendRequest/onEvent/onClientInvoke)');
      return true;
    } catch { return false; }
  };

  let storeSubscribed = false;
  let storeUnsub = null;
  let changeTimer = null;
  const pendingChanged = new Set();
  const subscribeStore = (store) => {
    if (storeSubscribed || typeof store.subscribe !== 'function') return;
    storeSubscribed = true;
    try {
      storeUnsub = store.subscribe((next, prev) => {
        try {
          if (!next || !prev) return;
          for (const k of Object.keys(next)) {
            if (next[k] !== prev[k]) pendingChanged.add(k);
          }
          dumpPopulated('change-imm');
          if (!pendingChanged.size || changeTimer) return;
          changeTimer = setTimeout(() => {
            changeTimer = null;
            const keys = [...pendingChanged].slice(0, 40);
            pendingChanged.clear();
            report(`[store] changed keys=[${keys.join(',').slice(0, 380)}]`);
            try {
              const cur = store.getState();
              for (const k of keys.filter((x) => CANDIDATE.test(x)).slice(0, 12)) {
                reportChunked(`[store] changed state.${k}=`, skel(cur[k], 2, k));
              }
            } catch { /* ignore */ }
            dumpPopulated('change');
          }, 600);
        } catch { /* ignore */ }
      });
      report('[store] subscribed');
    } catch { /* ignore */ }
  };

  const dumpStore = () => {
    try {
      const store = window.__hatch_store__;
      if (!store || typeof store.getState !== 'function') {
        report('[store] __hatch_store__ missing');
        return false;
      }
      subscribeStore(store);
      const st = store.getState();
      const keys = st && typeof st === 'object' ? Object.keys(st) : [];
      reportChunked(`[store] state topKeys(${keys.length}): `, keys.join(','));
      for (const k of keys) reportChunked(`[store] state.${k}=`, skel(st[k], 3, k));
      reportWalk('state', st, 'state');
      for (const name of ['__HATCH_GATEWAY_INIT__', '__hatchEarlyGatewayRuntimeState', '__HATCH_GATEWAY_QUERY_QUEUE__']) {
        try {
          const v = window[name];
          reportChunked(`[store] ${name}=`, v === undefined ? 'undefined' : skel(v, 3, name));
          if (v && typeof v === 'object') reportWalk(name, v, name);
        } catch { /* ignore */ }
      }
      try {
        const rt = window.__hatchEarlyGatewayRuntimeState
          && window.__hatchEarlyGatewayRuntimeState.activeRuntime;
        if (rt && typeof rt === 'object') {
          const proto = Object.getPrototypeOf(rt);
          const methods = proto
            ? Object.getOwnPropertyNames(proto).filter((k) => typeof proto[k] === 'function') : [];
          reportChunked('[store] activeRuntime proto methods: ', methods.join(','));
        }
      } catch { /* ignore */ }
      dumpGateway();
      installGatewayHooks();
      dumpPopulated('dump');
      return true;
    } catch { return false; }
  };
  // Dump once the app has hydrated, again later (identical lines
  // merge in the logbook; new/changed structure shows up). Poll
  // briefly in case the store appears after document_start.
  const storeTimers = [
    setTimeout(dumpStore, 8000),
    setTimeout(dumpStore, 30000),
  ];
  // Phase 4: install gateway hooks as soon as the runtime appears
  // (document_start: ideally before the page's first sendRequest).
  installGatewayHooks();
  let storePolls = 0;
  const storePoll = setInterval(() => {
    storePolls += 1;
    const store = window.__hatch_store__;
    if (store && typeof store.getState === 'function') subscribeStore(store);
    installGatewayHooks();
    // Phase 4: chat was still empty in April's phase-3 log and no
    // populated sample fired; watch up to ~10min, sample as soon as
    // messageIds>0, and once a minute report slice sizes so an
    // empty chat slice is diagnosable (messages may live elsewhere).
    if (dumpPopulated('poll')) { /* keep polling: later switches re-sample */ }
    else if (storePolls % 60 === 0) {
      try {
        const st = store && typeof store.getState === 'function' ? store.getState() || {} : {};
        const sizes = Object.keys(st).map((k) => {
          const v = st[k];
          const n = Array.isArray(v) ? v.length
            : v && typeof v === 'object' ? Object.keys(v).length : '-';
          return `${k}:${n}`;
        }).join(' ');
        const chat = st.chat || {};
        reportChunked(`[store] empty-chat t=${storePolls}s messageIds=${Array.isArray(chat.messageIds) ? chat.messageIds.length : '?'} slices: `, sizes);
      } catch { /* ignore */ }
    }
    if (storePolls >= 600) clearInterval(storePoll);
  }, 1000);

  const stop = () => {
    if (state.stopped) return;
    state.stopped = true;
    clearInterval(flushTimer);
    clearInterval(storePoll);
    if (changeTimer) clearTimeout(changeTimer);
    for (const t of scanTimers) clearTimeout(t);
    for (const t of storeTimers) clearTimeout(t);
    try { if (typeof storeUnsub === 'function') storeUnsub(); } catch { /* ignore */ }
    for (const [obj, key, orig, wrapped] of wrappedOriginals) {
      try { if (obj[key] === wrapped) obj[key] = orig; } catch { /* ignore */ }
    }
    wrappedOriginals.length = 0;
    hookedRuntime = null;
    window.removeEventListener('message', onMessage);
    try { if (window.WebSocket === WrappedWS) window.WebSocket = OrigWS; } catch { /* ignore */ }
    try { if (window.fetch === wrappedFetch) window.fetch = origFetch; } catch { /* ignore */ }
  };
  state.stop = stop;

  const onMessage = (event) => {
    if (event.source !== window || event.origin !== location.origin) return;
    if (!event.data) return;
    if (event.data.__abLocateFlush === 1) { flush(); return; }
    if (event.data.__abStoreDump === 1) { dumpStore(); return; }
    if (event.data.__abApiProbeStop === 1) stop();
  };
  window.addEventListener('message', onMessage);
  report(`locate on ${shapeUrl(location.href)} readyState=${document.readyState}`);
})();
