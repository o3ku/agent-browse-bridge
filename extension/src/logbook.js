// Extension diagnostic log (options page panel). Pure / chrome-agnostic so
// extension/test/mock-hub.mjs can drive it under node; background.js owns
// the storage.session persistence glue and options.js renders the entries.
//
// Design constraints:
//   - Always recording (the options toggle only shows/hides the panel):
//     a log that starts when you open the panel misses the failure you
//     opened it for. Entries are redacted before they are stored, capped
//     in a small ring, and kept in storage.session (gone when the browser
//     closes) by the background glue.
//   - Same-kind repeats merge into one entry with a count instead of
//     flooding the ring (a hub that is down reconnects on a backoff loop
//     and would otherwise evict everything else within minutes).

// 600: a muse [store] structure dump is dozens of chunked lines and
// must survive alongside [api] traffic until April copies the log.
export const LOG_CAPACITY = 600;
// Repeats of the same level+category+message within this window merge
// into the existing entry (count += 1, lastTs moves) rather than append.
export const LOG_MERGE_WINDOW_MS = 60_000;
export const LOG_STORAGE_KEY = 'abLogEntries';
// Options-page panel visibility preference (storage.local; the toggle
// controls display only, never whether recording happens).
export const LOG_PANEL_KEY = 'logPanelEnabled';
// API observation probe toggle (storage.local, default off). Unlike the
// panel toggle this controls recording itself: off = no probe injected,
// no [api] lines. See src/api-probe.js for the privacy contract.
export const API_PROBE_KEY = 'apiProbeEnabled';

const LEVELS = new Set(['info', 'warn', 'error']);
const MAX_MESSAGE_CHARS = 500;
// Phase 6 (v0.3.108): send-class probe lines + hook diagnostics are
// evicted last — the muse refresh/reconnect flood must not push
// April's send line out of the ring before she copies the log.
const PRIORITY_MESSAGE = /\[store\] (sendRequest|send-miss|send-signal|gateway hooks|runtime|snapshot replaced|diag)|name=(chat\.|chats\.|session\.|sessions\.list)/;
const isPriorityEntry = (e) => PRIORITY_MESSAGE.test(e.message);

function maskOpaque(value) {
  // Keep just enough to tell two secrets apart in a bug report, never
  // enough to use one.
  return value.length > 8 ? `${value.slice(0, 4)}…${value.slice(-2)}` : '***';
}

// Redact anything credential-shaped before it reaches storage or the
// panel: Bearer headers, token/secret/password key-values (JSON, query
// string, or `key: value` prose), UUIDs (pair request ids), and long
// hex / opaque runs (hub tokens are long hex). Runs on every add() and
// again on restore(), so a pre-redaction or hand-edited stored entry
// cannot resurrect a secret into the panel.
export function redactSecrets(text) {
  let out = String(text ?? '');
  out = out.replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, 'Bearer ***');
  out = out.replace(
    /(["']?(?:token|secret|password|passwd|authorization|api[_-]?key|pair[_-]?request[_-]?id)["']?\s*[:=]\s*["']?)(?!(?:Bearer|\*\*\*)\b)([^\s"',&}]+)/gi,
    (_m, prefix, value) => `${prefix}${maskOpaque(value)}`,
  );
  out = out.replace(
    /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi,
    (m) => maskOpaque(m.replace(/-/g, '')),
  );
  out = out.replace(/\b[0-9a-f]{32,}\b/gi, (m) => maskOpaque(m));
  // Long opaque runs (base64url-ish tokens without hex shape). The
  // lookaheads require a digit+letter mix so plain long words / paths
  // made of one class survive; separators break runs, so URLs are safe.
  out = out.replace(/\b(?=[A-Za-z0-9_-]*\d)(?=[A-Za-z0-9_-]*[A-Za-z])[A-Za-z0-9_-]{40,}\b/g,
    (m) => maskOpaque(m));
  return out;
}

function cleanEntry(raw) {
  if (!raw || typeof raw !== 'object') return null;
  const ts = Number(raw.ts);
  const lastTs = Number(raw.lastTs);
  if (!Number.isFinite(ts)) return null;
  const message = redactSecrets(raw.message).slice(0, MAX_MESSAGE_CHARS);
  if (!message) return null;
  return {
    ts,
    lastTs: Number.isFinite(lastTs) && lastTs >= ts ? lastTs : ts,
    level: LEVELS.has(raw.level) ? raw.level : 'info',
    category: String(raw.category || 'sw').slice(0, 32),
    message,
    count: Math.max(1, Math.floor(Number(raw.count)) || 1),
  };
}

export class LogBook {
  constructor({ capacity = LOG_CAPACITY, mergeWindowMs = LOG_MERGE_WINDOW_MS, now = Date.now } = {}) {
    this.capacity = capacity;
    this.mergeWindowMs = mergeWindowMs;
    this.now = now;
    this.entries = []; // oldest -> newest
  }

  // Returns the entry created or merged into. Merging searches the whole
  // ring (not just the tail) so alternating A/B/A/B error pairs collapse
  // too; the window is measured from the entry's last occurrence, so a
  // steady drip keeps merging while a recurrence after a quiet minute
  // starts a fresh, visible entry.
  add(level, category, message) {
    const ts = this.now();
    const clean = {
      level: LEVELS.has(level) ? level : 'info',
      category: String(category || 'sw').slice(0, 32),
      message: redactSecrets(message).slice(0, MAX_MESSAGE_CHARS),
    };
    if (!clean.message) return null;
    for (let i = this.entries.length - 1; i >= 0; i -= 1) {
      const e = this.entries[i];
      if (ts - e.lastTs > this.mergeWindowMs) break; // entries are chronological by lastTs merge updates below
      if (e.level === clean.level && e.category === clean.category && e.message === clean.message) {
        e.count += 1;
        e.lastTs = ts;
        // Keep the ring ordered by last occurrence so the merge scan's
        // early break and the capacity trim both stay correct.
        this.entries.splice(i, 1);
        this.entries.push(e);
        return e;
      }
    }
    const entry = { ts, lastTs: ts, ...clean, count: 1 };
    this.entries.push(entry);
    this.trim();
    return entry;
  }

  // Capacity trim: oldest non-priority first, priority (send-class
  // probe lines) only when nothing else can go.
  trim() {
    while (this.entries.length > this.capacity) {
      const i = this.entries.findIndex((e) => !isPriorityEntry(e));
      this.entries.splice(i >= 0 ? i : 0, 1);
    }
  }

  // Merge persisted entries (older) under whatever was already recorded
  // this SW lifetime: a cold start logs before the async storage read
  // lands, and those fresh entries must not be overwritten by the
  // restore. Restored entries are re-validated and re-redacted.
  restore(stored) {
    if (!Array.isArray(stored)) return;
    const restored = stored.map(cleanEntry).filter(Boolean);
    const fresh = this.entries;
    this.entries = [...restored, ...fresh]
      .sort((a, b) => a.lastTs - b.lastTs);
    this.trim();
  }

  clear() {
    this.entries = [];
  }

  list() {
    return this.entries.map((e) => ({ ...e }));
  }

  // Plain-text rendering for the panel's copy button (and bug reports).
  static format(entries) {
    return entries.map((e) => {
      const time = new Date(e.ts).toISOString();
      const repeat = e.count > 1 ? ` (×${e.count}, last ${new Date(e.lastTs).toISOString()})` : '';
      return `${time} [${e.level}] [${e.category}] ${e.message}${repeat}`;
    }).join('\n');
  }
}
