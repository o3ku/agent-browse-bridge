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
    if (queue.length > 200) queue.shift();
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

  const stop = () => {
    if (state.stopped) return;
    state.stopped = true;
    clearInterval(flushTimer);
    for (const t of scanTimers) clearTimeout(t);
    window.removeEventListener('message', onMessage);
    try { if (window.WebSocket === WrappedWS) window.WebSocket = OrigWS; } catch { /* ignore */ }
    try { if (window.fetch === wrappedFetch) window.fetch = origFetch; } catch { /* ignore */ }
  };
  state.stop = stop;

  const onMessage = (event) => {
    if (event.source !== window || event.origin !== location.origin) return;
    if (!event.data) return;
    if (event.data.__abLocateFlush === 1) { flush(); return; }
    if (event.data.__abApiProbeStop === 1) stop();
  };
  window.addEventListener('message', onMessage);
  report(`locate on ${shapeUrl(location.href)} readyState=${document.readyState}`);
})();
