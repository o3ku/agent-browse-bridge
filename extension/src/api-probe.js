// Read-only API observation probe, MAIN world (diagnostic only).
//
// Purpose: decide whether the sites' network APIs could replace DOM
// scraping. When the user turns the probe on (options page, default
// off), the SW injects this into the claim tab alongside the page
// observer; it hooks fetch / XMLHttpRequest / WebSocket / EventSource
// and reports one line per distinct call shape:
//
//   fetch POST muse.ai/api/threads/:id/messages?x -> 200
//     req={content:string} res={id:string,messages:array(3)[{...}]}
//   ws open wss://hark.com/ws/chat
//   ws msg hark.com/ws/chat {type:string,delta:string} (x42)
//
// Privacy contract — structure only, never content:
//   - URL: host + pathname with id-shaped segments collapsed to :id,
//     query parameter NAMES only (no values).
//   - Bodies: JSON skeleton (key names + value types, string lengths),
//     never values. Non-JSON bodies are reported as type/length only.
//   - Headers are never read, so no token/cookie can leak here. The
//     SW additionally runs every line through logbook redaction.
//   - Responses are read from a clone() and only when JSON and not
//     huge; streaming (SSE) bodies are never consumed.
//
// The hooks are transparent: originals are called with the original
// this/arguments and their return values/promises pass through
// untouched; observation failures are swallowed. Stop restores the
// originals (when nothing else wrapped them meanwhile).
//
// Repeat shapes (polling endpoints, streaming WS frames) coalesce:
// the first occurrence reports immediately, repeats within 5 s only
// count, and the next report carries the suppressed count.
//
// Lines cross to the ISOLATED bridge via window.postMessage
// {__abApiProbe:1, line}, same channel/generation discipline as the
// page observer. Classic script; tested under node:vm in
// extension/test/mock-hub.mjs.
(() => {
  const KEY = '__abApiProbe';
  const generation = window.__abPageGeneration;
  const existing = window[KEY];
  if (existing && !existing.stopped) {
    // Already installed — possibly at document_start, where the
    // WebSocket hook beat page scripts. Replacing it now would lose
    // that early hook, so keep the first instance regardless of
    // generation; stop still works via the stop post.
    return;
  }
  const state = { stopped: false, generation, stop: null };
  window[KEY] = state;

  const MAX_LINE = 460; // logbook caps messages at 500 chars
  const MAX_BODY_BYTES = 1024 * 1024;
  const COALESCE_MS = 5000;

  // ---- skeleton: keys + types only, never values ----
  const skeleton = (value, depth = 0) => {
    if (value === null) return 'null';
    if (Array.isArray(value)) {
      if (!value.length) return 'array(0)';
      if (depth >= 3) return `array(${value.length})`;
      return `array(${value.length})[${skeleton(value[0], depth + 1)}]`;
    }
    switch (typeof value) {
      case 'string': return `string(${value.length})`;
      case 'number': return 'number';
      case 'boolean': return 'boolean';
      case 'object': {
        const keys = Object.keys(value);
        if (depth >= 3 || !keys.length) return `object(${keys.length})`;
        const shown = keys.slice(0, 24)
          .map((k) => `${k}:${skeleton(value[k], depth + 1)}`);
        if (keys.length > 24) shown.push(`…+${keys.length - 24}`);
        return `{${shown.join(',')}}`;
      }
      default: return typeof value;
    }
  };

  const skeletonOfText = (text) => {
    if (typeof text !== 'string' || !text) return '';
    if (text.length > MAX_BODY_BYTES) return `text(${text.length})`;
    try {
      return skeleton(JSON.parse(text));
    } catch {
      return `text(${text.length})`;
    }
  };

  // Host + path with id-shaped segments collapsed; query names only.
  const shapeUrl = (raw) => {
    try {
      const u = new URL(String(raw), location.href);
      const path = u.pathname.split('/').map((seg) => {
        if (!seg) return seg;
        if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(seg)) return ':id';
        if (/^\d+$/.test(seg)) return ':id';
        if (/^[0-9a-f]{16,}$/i.test(seg)) return ':id';
        if (seg.length >= 24 && /[0-9]/.test(seg) && /[a-zA-Z]/.test(seg)) return ':id';
        return seg;
      }).join('/');
      const names = [...new Set([...u.searchParams.keys()])];
      return u.host + path + (names.length ? `?${names.join('&')}` : '');
    } catch {
      return '(bad-url)';
    }
  };

  // ---- coalesced reporting ----
  const seen = new Map(); // line -> {lastAt, suppressed}
  const report = (line) => {
    if (state.stopped || window[KEY] !== state) return;
    const clean = String(line).slice(0, MAX_LINE);
    // Coalesce by shape: the elapsed-ms field differs per call and
    // must not defeat merging (polling endpoints would flood).
    const key = clean.replace(/ \d+ms\b/, '');
    const now = Date.now();
    const prev = seen.get(key);
    if (prev && now - prev.lastAt < COALESCE_MS) {
      prev.suppressed += 1;
      return;
    }
    const suffix = prev && prev.suppressed ? ` (x${prev.suppressed + 1})` : '';
    seen.set(key, { lastAt: now, suppressed: 0 });
    if (seen.size > 300) seen.delete(seen.keys().next().value);
    try {
      window.postMessage({ __abApiProbe: 1, line: clean + suffix }, location.origin);
    } catch { /* page tearing down */ }
  };

  const bodySkeleton = (body) => {
    try {
      if (body == null) return '';
      if (typeof body === 'string') return skeletonOfText(body);
      if (typeof URLSearchParams !== 'undefined' && body instanceof URLSearchParams) {
        return `form{${[...new Set([...body.keys()])].join(',')}}`;
      }
      if (typeof FormData !== 'undefined' && body instanceof FormData) {
        return `form{${[...new Set([...body.keys()])].join(',')}}`;
      }
      if (typeof Blob !== 'undefined' && body instanceof Blob) return `blob(${body.size})`;
      if (body instanceof ArrayBuffer) return `bytes(${body.byteLength})`;
      return typeof body;
    } catch {
      return '';
    }
  };

  // ---- fetch ----
  const origFetch = window.fetch;
  const wrappedFetch = function (...args) {
    const started = Date.now();
    let method = 'GET';
    let url = '';
    let reqShape = '';
    try {
      const [input, init] = args;
      if (input && typeof input === 'object' && 'url' in input) {
        url = input.url;
        method = (init && init.method) || input.method || 'GET';
        if (init && init.body != null) reqShape = bodySkeleton(init.body);
      } else {
        url = String(input);
        method = (init && init.method) || 'GET';
        if (init && init.body != null) reqShape = bodySkeleton(init.body);
      }
    } catch { /* observation only */ }
    const promise = origFetch.apply(this, args);
    try {
      promise.then((res) => {
        try {
          const type = (res.headers && res.headers.get('content-type')) || '';
          const len = Number(res.headers && res.headers.get('content-length')) || 0;
          const base = `fetch ${String(method).toUpperCase()} ${shapeUrl(url)} -> ${res.status}`
            + ` ${Date.now() - started}ms`
            + (reqShape ? ` req=${reqShape}` : '');
          if (/json/i.test(type) && len <= MAX_BODY_BYTES && res.clone) {
            res.clone().text().then(
              (text) => report(`${base} res=${skeletonOfText(text)}`),
              () => report(base),
            );
          } else {
            report(base + (type ? ` ${type.split(';')[0]}` : ''));
          }
        } catch { /* observation only */ }
      }, (err) => {
        report(`fetch ${String(method).toUpperCase()} ${shapeUrl(url)} -> error ${err && err.name || 'Error'}`);
      });
    } catch { /* observation only */ }
    return promise;
  };
  if (typeof origFetch === 'function') window.fetch = wrappedFetch;

  // ---- XMLHttpRequest ----
  const XHR = window.XMLHttpRequest;
  let origOpen = null;
  let origSend = null;
  let wrappedOpen = null;
  let wrappedSend = null;
  if (XHR && XHR.prototype) {
    origOpen = XHR.prototype.open;
    origSend = XHR.prototype.send;
    wrappedOpen = function (method, url, ...rest) {
      try { this.__abProbe = { method: String(method || 'GET'), url: String(url || '') }; } catch { /* ignore */ }
      return origOpen.call(this, method, url, ...rest);
    };
    wrappedSend = function (body) {
      try {
        const info = this.__abProbe || { method: 'GET', url: '' };
        const reqShape = bodySkeleton(body);
        this.addEventListener('loadend', () => {
          try {
            let resShape = '';
            if (!this.responseType || this.responseType === 'text' || this.responseType === 'json') {
              const text = this.responseType === 'json'
                ? (this.response ? skeleton(this.response) : '')
                : skeletonOfText(this.responseText || '');
              resShape = text;
            }
            report(`xhr ${info.method.toUpperCase()} ${shapeUrl(info.url)} -> ${this.status}`
              + (reqShape ? ` req=${reqShape}` : '')
              + (resShape ? ` res=${resShape}` : ''));
          } catch { /* observation only */ }
        });
      } catch { /* observation only */ }
      return origSend.call(this, body);
    };
    XHR.prototype.open = wrappedOpen;
    XHR.prototype.send = wrappedSend;
  }

  // ---- WebSocket ----
  const OrigWS = window.WebSocket;
  let WrappedWS = null;
  if (typeof OrigWS === 'function') {
    WrappedWS = function (url, protocols) {
      const ws = protocols === undefined ? new OrigWS(url) : new OrigWS(url, protocols);
      try {
        const where = shapeUrl(url);
        report(`ws open ${where}`);
        ws.addEventListener('message', (event) => {
          try {
            const data = event.data;
            if (typeof data === 'string') {
              report(`ws msg ${where} ${skeletonOfText(data)}`);
            } else if (data && typeof data.size === 'number') {
              report(`ws msg ${where} blob(${data.size})`);
            } else if (data instanceof ArrayBuffer) {
              report(`ws msg ${where} bytes(${data.byteLength})`);
            }
          } catch { /* observation only */ }
        });
        const origSendWs = ws.send.bind(ws);
        ws.send = (data) => {
          try {
            report(`ws send ${where} ${typeof data === 'string' ? skeletonOfText(data) : typeof data}`);
          } catch { /* observation only */ }
          return origSendWs(data);
        };
      } catch { /* observation only */ }
      return ws;
    };
    WrappedWS.prototype = OrigWS.prototype;
    for (const k of ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED']) {
      try { WrappedWS[k] = OrigWS[k]; } catch { /* ignore */ }
    }
    window.WebSocket = WrappedWS;
  }

  // ---- EventSource (SSE) ----
  const OrigES = window.EventSource;
  let WrappedES = null;
  if (typeof OrigES === 'function') {
    WrappedES = function (url, opts) {
      const es = opts === undefined ? new OrigES(url) : new OrigES(url, opts);
      try {
        const where = shapeUrl(url);
        report(`sse open ${where}`);
        es.addEventListener('message', (event) => {
          try { report(`sse msg ${where} ${skeletonOfText(String(event.data || ''))}`); } catch { /* ignore */ }
        });
      } catch { /* observation only */ }
      return es;
    };
    WrappedES.prototype = OrigES.prototype;
    for (const k of ['CONNECTING', 'OPEN', 'CLOSED']) {
      try { WrappedES[k] = OrigES[k]; } catch { /* ignore */ }
    }
    window.EventSource = WrappedES;
  }

  const stop = () => {
    if (state.stopped) return;
    state.stopped = true;
    window.removeEventListener('message', onMessage);
    // Restore originals only if ours are still on top; if the page (or
    // another tool) wrapped again, leave their wrapper alone — ours
    // goes inert via state.stopped/report's guard.
    try { if (window.fetch === wrappedFetch) window.fetch = origFetch; } catch { /* ignore */ }
    try {
      if (XHR && XHR.prototype.open === wrappedOpen) XHR.prototype.open = origOpen;
      if (XHR && XHR.prototype.send === wrappedSend) XHR.prototype.send = origSend;
    } catch { /* ignore */ }
    try { if (window.WebSocket === WrappedWS) window.WebSocket = OrigWS; } catch { /* ignore */ }
    try { if (window.EventSource === WrappedES) window.EventSource = OrigES; } catch { /* ignore */ }
  };
  state.stop = stop;

  const onMessage = (event) => {
    if (event.source !== window || event.origin !== location.origin) return;
    if (!event.data || event.data.__abApiProbeStop !== 1) return;
    if (state.generation && event.data.generation !== state.generation) return;
    stop();
  };
  window.addEventListener('message', onMessage);
  report(`probe on ${shapeUrl(location.href)}`);
})();
