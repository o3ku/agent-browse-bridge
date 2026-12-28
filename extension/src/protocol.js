// Protocol constants and pure helpers (docs/ext-protocol.md v3: v2 +
// recover_runtime debugger sleep fallback; hub still accepts v1/v2, §11).
// No DOM access here: this module is unit-tested under node
// (extension/test/mock-hub.mjs), so chrome.* is only touched through a
// guarded globalThis lookup.

export const PROTO_VERSION = 3;
export const DEBUGGER_PAUSED_CODE = 'debugger_paused';
// Single source of truth is manifest.json: the SW reports the version the
// browser actually loaded, so a manifest-only bump can never again make
// the hub warn "extension old" about the current build (0.4.8 shipped
// with this literal still at 0.4.7). The literal is only the node-test
// fallback; scripts/check-js.mjs fails CI if it drifts from the manifest.
export const EXT_VERSION =
  globalThis.chrome?.runtime?.getManifest?.()?.version || '0.4.48';
export const DEFAULT_HUB_URL = 'ws://127.0.0.1:3220/api/ext';

// Frame caps are asymmetric (protocol §1): hub -> extension carries only
// expressions/text; extension -> hub carries transcript html.
export const MAX_INBOUND_BYTES = 1 * 1024 * 1024;
export const MAX_OUTBOUND_BYTES = 16 * 1024 * 1024;

export const SITES = {
  muse: 'muse.ai',
  hark: 'hark.com',
};

// Extension-side execution caps (protocol §4). The hub applies its own,
// shorter, per-call deadlines and silently drops late responses.
export const METHOD_TIMEOUTS_MS = {
  eval: 120_000,
  navigate: 30_000,
  reload: 30_000,
  recover_runtime: 45_000,
  snapshot: 60_000,
  click: 60_000,
  press: 30_000,
  fill: 60_000,
  upload: 120_000,
  upload_begin: 30_000,
  upload_chunk: 30_000,
  upload_commit: 120_000,
  upload_abort: 5_000,
  status: 5_000,
  open: 15_000,
  close: 5_000,
  close_tab: 5_000,
  claim: 5_000,
  release: 5_000,
  prune: 10_000,
};

export class ExtError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

export function siteForUrl(url) {
  let host;
  try {
    host = new URL(url).hostname;
  } catch {
    return null;
  }
  for (const [site, siteHost] of Object.entries(SITES)) {
    if (host === siteHost) return site;
  }
  return null;
}

export function requireSite(site) {
  if (!Object.prototype.hasOwnProperty.call(SITES, site)) {
    throw new ExtError('invalid_params', `unknown site: ${String(site).slice(0, 64)}`);
  }
  return site;
}

// browserId is a label + hostname (protocol §2); keep it log/registry safe.
export function validBrowserId(id) {
  return typeof id === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(id);
}

// Auto-pairing (protocol §2.1): an unpaired extension connects to the default
// hub address (or the last one that worked) and sends a pair_request; the hub
// console confirms and issues the token over that connection. The only address
// the user can edit is host/port on the options page — no pairing link.
function validHubHost(host) {
  return /^[A-Za-z0-9._-]+$/.test(host) || /^\[[0-9A-Fa-f:]+\]$/.test(host);
}

export function hubUrlFromHostPort(host, port) {
  const h = String(host ?? '').trim();
  const p = Number(port);
  if (!validHubHost(h)) {
    throw new ExtError('invalid_params', 'hub 地址只能是 IP 或主机名');
  }
  if (!Number.isInteger(p) || p < 1 || p > 65535) {
    throw new ExtError('invalid_params', 'hub 端口须为 1–65535');
  }
  return `ws://${h}:${p}/api/ext`;
}

// One hub address per extension (April 2026-12-25): the options page has a
// single address field. Accept `host`, `host:port`, `[ipv6]:port` (bare:
// ws + default port 3220), or a pasted ws://…/wss://… URL.
// A full URL keeps its scheme and port semantics (issue #13 item 5):
// wss never downgrades to ws, an explicit default port (ws://h:80,
// wss://h:443) and a port-less URL keep meaning 80/443 — never rewritten
// to 3220. URL normalization drops an explicit default port, so those
// store in the equivalent port-less form. Any other scheme is rejected
// explicitly instead of being silently reinterpreted as a hostname.
// Nothing is silently discarded (issue #13 G): a full URL's path must be
// exactly /api/ext (no path, `/`, /api/ext/ and any other path are all
// rejected) and neither form may carry a query or fragment, not even an
// empty `?`/`#`. A bare address may likewise end in exactly /api/ext.
// Port 0 is rejected in a full URL just as in the bare form.
export function hubUrlFromAddress(address) {
  let a = String(address ?? '').trim();
  if (!a) throw new ExtError('invalid_params', '请填写 hub 地址');
  if (/^[A-Za-z][A-Za-z0-9+.-]*:\/\//.test(a)) {
    let url;
    try { url = new URL(a); } catch { throw new ExtError('invalid_params', 'hub 地址无效'); }
    if (url.protocol !== 'ws:' && url.protocol !== 'wss:') {
      throw new ExtError('invalid_params', 'hub 地址协议只支持 ws:// 或 wss://');
    }
    if (url.username || url.password) {
      throw new ExtError('invalid_params', 'hub 地址不能带用户名/密码');
    }
    // URL accepts port 0 (and normalizes 000 to 0); hubUrlFromHostPort
    // already rejects it for the bare form, so reject it here too.
    if (url.port === '0') {
      throw new ExtError('invalid_params', 'hub 端口须为 1–65535');
    }
    // url.search/url.hash are '' for a bare trailing `?`/`#`, so check the
    // raw text for those delimiters as well.
    if (url.pathname !== '/api/ext' || url.search || url.hash || /[?#]/.test(a)) {
      throw new ExtError('invalid_params', 'hub 地址路径须为 /api/ext，且不能带查询参数或片段');
    }
    // URL.hostname for IPv6 already carries the brackets ([::1]).
    if (!validHubHost(url.hostname)) {
      throw new ExtError('invalid_params', 'hub 地址只能是 IP 或主机名');
    }
    const port = url.port ? `:${url.port}` : '';
    return `${url.protocol}//${url.hostname}${port}/api/ext`;
  }
  if (/[?#]/.test(a)) {
    throw new ExtError('invalid_params', 'hub 地址路径须为 /api/ext，且不能带查询参数或片段');
  }
  const slash = a.indexOf('/');
  if (slash !== -1) {
    if (a.slice(slash) !== '/api/ext') {
      throw new ExtError('invalid_params', 'hub 地址路径须为 /api/ext，且不能带查询参数或片段');
    }
    a = a.slice(0, slash);
  }
  const m = a.match(/^(\[[0-9A-Fa-f:]+\]|[^:]+)(?::(\d+))?$/);
  if (!m) throw new ExtError('invalid_params', 'hub 地址格式：主机或 主机:端口');
  return hubUrlFromHostPort(m[1], m[2] || 3220);
}

// Display form of the stored hubUrl for the single address field.
// Plain ws with an explicit port displays as host:port; wss or a
// port-less URL displays as the full URL, so re-saving the field
// round-trips exactly (hubUrlFromAddress(addressOfHubUrl(u)) === u
// for every normalized u) instead of downgrading wss or inventing
// port 3220.
export function addressOfHubUrl(hubUrl) {
  try {
    const url = new URL(hubUrl);
    if (url.protocol === 'ws:' && url.port) return url.host;
    if (url.protocol === 'ws:' || url.protocol === 'wss:') {
      return `${url.protocol}//${url.host}/api/ext`;
    }
  } catch { /* fall through to the default display */ }
  return '127.0.0.1:3220';
}

// Binding key a pairing token is bound to (protocol §10), stored in the
// pairedHost field: scheme://host:port, scheme included (issue #13 G) —
// ws://h:3220 and wss://h:3220 are different addresses, so a token paired
// over one protocol is never hello-ed over the other. A token is only ever
// sent in a hello to the exact key it was paired with. Changing the hub
// address means disconnecting from the old hub, dropping the old pairing and
// pair_request-ing the new address for a fresh console confirmation.
// URL normalization makes an explicit default port (ws://h:80,
// wss://h:443) key identically to the port-less form. A stored pre-scheme
// key (bare host:port) never matches, so such a pairing is dropped and
// re-paired rather than trusted under an unknown protocol.
export function pairingKeyOfHubUrl(hubUrl) {
  try {
    const url = new URL(hubUrl);
    if (url.protocol !== 'ws:' && url.protocol !== 'wss:') return null;
    return `${url.protocol}//${url.host}`;
  } catch { return null; }
}

// Split a stored hubUrl back into the options page's host/port fields.
export function parseHubUrl(hubUrl) {
  try {
    const url = new URL(hubUrl || DEFAULT_HUB_URL);
    // Port-less URL means the scheme default (ws 80 / wss 443), not 3220.
    return { host: url.hostname, port: Number(url.port) || (url.protocol === 'wss:' ? 443 : 80) };
  } catch {
    return { host: '127.0.0.1', port: 3220 };
  }
}

// Browser family for the pair_request / the hub's default node name
// (`edge-<machine>`). Brands first (Edge/Vivaldi identify there), UA fallback.
export function detectBrowserKind(userAgent = '', brands = []) {
  const names = (brands || []).map((b) => String(b?.brand || b || '').toLowerCase());
  const ua = String(userAgent || '');
  if (names.some((n) => n.includes('vivaldi')) || /Vivaldi\//.test(ua)) return 'vivaldi';
  if (names.some((n) => n.includes('microsoft edge')) || /Edg\//.test(ua)) return 'edge';
  if (names.some((n) => n.includes('brave')) || /Brave\//.test(ua)) return 'brave';
  if (/OPR\//.test(ua)) return 'opera';
  if (names.some((n) => n.includes('helium')) || /Helium\//.test(ua)) return 'helium';
  if (names.some((n) => n === 'arc' || n.includes('arc browser')) || /\bArc\//.test(ua)) return 'arc';
  if (names.some((n) => n.includes('chromium'))) return 'chromium';
  if (names.some((n) => n.includes('google chrome')) || /Chrome\//.test(ua)) return 'chrome';
  return 'unknown';
}

// Exponential backoff with jitter (protocol §7): 1s doubling, 10s cap.
export function backoffMs(attempt, random = Math.random) {
  const base = Math.min(10_000, 1000 * 2 ** Math.max(0, attempt));
  return Math.round(base * (0.8 + random() * 0.4));
}

const encoder = new TextEncoder();
export function byteLength(text) {
  return encoder.encode(text).length;
}

// Error messages go to diagnostics logs: no page text, no token, capped.
export function truncateMessage(message) {
  const text = String(message ?? '');
  return text.length > 500 ? `${text.slice(0, 500)}…` : text;
}
