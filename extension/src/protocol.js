// Protocol constants and pure helpers (docs/ext-protocol.md v1).
// No chrome.* or DOM access here: this module is unit-tested under node
// (extension/test/mock-hub.mjs).

export const PROTO_VERSION = 1;
export const EXT_VERSION = '0.1.0';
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
  snapshot: 60_000,
  click: 60_000,
  press: 30_000,
  fill: 60_000,
  upload: 120_000,
  status: 5_000,
  open: 15_000,
  close: 5_000,
  close_tab: 5_000,
  claim: 5_000,
  release: 5_000,
  prune: 10_000,
};

// Stage 3 primitives: known to the protocol, not implemented yet. They are
// answered with unknown_method (the version-skew code) so the hub can tell
// the user to update the extension instead of treating it as a page error.
export const STAGE3_METHODS = ['snapshot', 'click', 'press', 'fill', 'upload'];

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

// Parse a pairing link pasted into the options page:
//   http://127.0.0.1:3220/#pair=<key>
// Returns { hubUrl, token } where hubUrl is the /api/ext WebSocket URL on the
// same host/port, so a hub on a non-default port still pairs. A ws(s) URL
// with a #pair= fragment is accepted too. Throws ExtError('invalid_params').
export function parsePairLink(input) {
  const text = String(input ?? '').trim();
  let url;
  try {
    url = new URL(text);
  } catch {
    throw new ExtError('invalid_params', '不是有效的配对链接');
  }
  const frag = new URLSearchParams(url.hash.replace(/^#/, ''));
  const token = frag.get('pair') || '';
  if (!/^[A-Za-z0-9_-]{16,256}$/.test(token)) {
    throw new ExtError('invalid_params', '配对链接里没有有效的 #pair= 密钥');
  }
  if (!['http:', 'https:', 'ws:', 'wss:'].includes(url.protocol)) {
    throw new ExtError('invalid_params', '配对链接协议不支持');
  }
  // Loopback only (protocol §1/§10): a pasted remote link would send the
  // token off-machine and hand a remote host control of local tabs.
  if (!['127.0.0.1', 'localhost', '[::1]', '::1'].includes(url.hostname)) {
    throw new ExtError('invalid_params', '配对链接主机必须是本机 loopback（127.0.0.1 / localhost / [::1]）');
  }
  const scheme = url.protocol === 'https:' || url.protocol === 'wss:' ? 'wss:' : 'ws:';
  return { hubUrl: `${scheme}//${url.host}/api/ext`, token };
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
