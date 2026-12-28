// Tab claims, marks and the stage 1+2 primitives (protocol §3/§4/§5);
// stage 3 debugger primitives live in debugger.js and are delegated to.
// All browser access goes through the injected adapter (chrome-adapter.js in
// the extension, a fake in extension/test/mock-hub.mjs).
//
// Adapter interface:
//   listTabs() -> [{id,url,title,active,lastAccessed,windowId}]
//   getTab(id) -> tab | null
//   createTab({url,active}) -> tab
//   updateTab(id, props) / removeTab(id) / reloadTab(id)
//   restoreWindow(windowId)
//   executeScript(tabId, expression) -> {value, via} (MAIN world, promise
//     awaited; page errors throw ExtError('eval_error') with .via)
//   waitNavigation(tabId, timeoutMs) -> committed url | null (soft timeout)
//   injectObserver(tabId, generation, {probe}) / stopObserver(tabId)
//   stopProbe(tabId, generation) // API probe toggle off (observer stays)
//   sessionGet(key) / sessionSet(key, value)   // chrome.storage.session
//   debuggerAttach(tabId) / debuggerDetach(tabId)
//   debuggerSend(tabId, method, params) -> CDP result (debugger.js)

import { EXT_VERSION, ExtError, SITES, requireSite, siteForUrl } from './protocol.js';
import { DebuggerSessions, RUNTIME_RECOVERY_REASONS, STARTUP_RECOVERY_REASON } from './debugger.js';

const TABS_THROTTLE_MS = 500;
const NAV_SOFT_TIMEOUT_MS = 5_000;
const PAGE_KINDS = new Set(['transcript', 'activity', 'navigated']);
// SW-side page-event rate limit (protocol §5): the real observer already
// coalesces to one sample per 200 ms, so legitimate events arrive at
// most ~5/s per tab; anything faster is a page script forging the
// postMessage bridge. Leading edge passes, the rest merge into one
// trailing event per window (highest-priority kind wins).
const PAGE_EVENT_MIN_INTERVAL_MS = 200;
const PAGE_KIND_PRIORITY = { activity: 1, transcript: 2, navigated: 3 };

// P0-5: a dispatch whose hub deadline already passed is abandoned; its
// handler must not START (or continue to) a side effect afterwards — a
// queued write that lands late is a duplicate the hub already reported
// as timed out. Every side-effecting step below re-checks this.
export function throwIfAbandoned(context, method) {
  if (context?.abandoned) {
    throw new ExtError('timeout', `${method} abandoned by hub deadline`);
  }
}

// Eval expressions the discarded-wake retry may repeat: page-api read
// ops and trivial probes only. Anything else (send/decide/stop/... or
// an unrecognised expression) may carry side effects, and an
// interrupted-by-navigation failure does not prove it never ran, so
// it is never auto-retried (P0-5).
const READ_ONLY_EVAL_OPS = new Set(['list', 'history', 'activity', 'probe', 'ping', 'status', 'download_chunk']);
export function isReadOnlyEval(expression) {
  const m = /"op"\s*:\s*"([a-z_]+)"/.exec(expression || '');
  if (m) return READ_ONLY_EVAL_OPS.has(m[1]);
  return /^(document\.readyState|location\.href)\b/.test((expression || '').trim());
}

export class TabManager {
  constructor(adapter, opts = {}) {
    this.adapter = adapter;
    this.sendEvent = opts.sendEvent || (() => false);
    this.log = opts.log || (() => {});
    this.logEvent = opts.logEvent || null;
    this.timers = opts.timers || { setTimeout: (...a) => globalThis.setTimeout(...a), clearTimeout: (id) => globalThis.clearTimeout(id) };
    this.now = opts.now || Date.now;
    this.claims = new Map(); // site -> tabId (persisted as abClaims)
    this.debuggerPaused = new Map(); // tabId -> {site}; identity guards a concurrent resume
    this.pauseRetry = null;
    this.debuggerPausePersist = Promise.resolve();
    this.marks = {}; // abTabs mirror: { [tabId]: {site,url} }
    this.stateLoading = null; // cached load promise (marks + claims)
    this.evalVia = {}; // site -> 'direct' | 'nonce' (last eval path, §4)
    this.lastTabsJson = null;
    this.tabsTimer = null;
    this.recentNav = new Map(); // tabId -> {url, at} dedupe onUpdated/onCommitted
    this.observerTabs = new Map(); // tabId -> url last injected (stage 4, §5)
    // Fresh per SW lifetime: seeded into both page worlds on injection
    // so a new SW/extension generation replaces an orphaned bridge/
    // observer instead of being blocked by its guard (page-bridge.js).
    // Math.random is fine: the token is page-readable in the MAIN world
    // and only distinguishes SW generations — not a secret, never used
    // for authentication.
    // Generation carries the extension version: bridge/observer
    // state in-page therefore proves WHICH build injected it
    // (update without page refresh replaces + verifies, below).
    this.observerGeneration = opts.observerGeneration
      || `${EXT_VERSION}:${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
    this.startupHealthCheck = !!opts.startupHealthCheck;
    this.claimWaitMs = opts.claimWaitMs ?? (this.startupHealthCheck ? 1_500 : 0);
    this.startupChecked = new Set(); // sites checked this SW lifetime
    this.startupChecks = {}; // site -> last {result,reason,ms,...}
    this.pendingStartupReason = null; // install/update/version-change
    this.observerQueues = new Map(); // tabId -> tail promise (inject/stop serialisation)
    // API observation probe (diagnostic, options toggle, default off):
    // injected with the observer into claim tabs only while enabled.
    this.probeEnabled = !!opts.probeEnabled;
    this.probeGate = { windowStart: 0, count: 0 }; // SW-side flood cap
    this.pageEventGates = new Map(); // tabId -> {lastAt, pendingKind, timer}
    this.debugger = new DebuggerSessions(adapter, {
      sendEvent: this.sendEvent,
      log: this.log,
      logEvent: this.logEvent,
      timers: this.timers,
      now: this.now,
      isTabPaused: (tabId) => this.isDebuggerPaused(tabId),
      onUserCancel: (tabId, site) => this.pauseDebuggerTab(tabId, site),
    });
  }

  // welcome.policy (protocol §2): debugger idle-detach interval (§6).
  setPolicy(policy) {
    this.debugger.setPolicy(policy);
  }

  // chrome.debugger.onDetach (background glue): DevTools takeover, user
  // cancel, tab closed (protocol §5 attach event reasons).
  onDebuggerDetach(tabId, reason) {
    return this.debugger.onExternalDetach(tabId, reason);
  }

  // SW startup: detach muse/hark targets still attached from before the
  // SW was recycled (sessions are in-memory, Chrome attach is not).
  async reconcileDebugger() {
    await this.debugger.reconcile();
  }

  // Cross-machine upload assembly cleanup (§4): alarm sweep of expired
  // assemblies, and local abort of everything in flight on disconnect.
  async sweepUploads() {
    return this.debugger.sweepUploads();
  }

  async abortAllUploads() {
    return this.debugger.abortAllUploads();
  }

  /// Hub connection dropped: uploads abort at once; a permanent debugger keep gets a bounded grace so
  /// it never outlives a hub that is not coming back (debugger.js KEEP_HUB_GONE_MS).
  hubDisconnected() {
    this.debugger.hubDisconnected();
  }

  // muse gateway keepalive poke (SW 10 s interval + 1 min alarm): background/unfocused,
  // the muse page releases its gateway runtime (activeRuntime null)
  // and hub calls fail until the user focuses the window. The page
  // observer heartbeats retain/INIT in-page, but background timers
  // throttle hard; this SW-driven eval is the backstop. Best-effort:
  // a discarded/loading tab just misses this round.
  async keepaliveMuse() {
    await this.loadState();
    const tabId = this.claims.get('muse');
    if (tabId == null) return;
    const tab = await this.adapter.getTab(tabId).catch(() => null);
    if (!tab || siteForUrl(tab.url) !== 'muse' || tab.discarded) return;
    // Resident bridge channel first: message delivery is not subject
    // to background timer throttling; eval poke is the fallback when
    // no bridge is listening (observer not yet injected).
    if (typeof this.adapter.keepaliveTab === 'function') {
      try { await this.adapter.keepaliveTab(tabId); return; } catch { /* fall through */ }
    }
    const expr = `(() => { try {
      const g = window.__hatchEarlyGatewayRuntimeState;
      const rt = g && typeof g === 'object' ? g.activeRuntime : null;
      if (rt && typeof rt === 'object') {
        if (!rt.__abRetained) { rt.__abRetained = true;
          if (typeof rt.retainForDocument === 'function') rt.retainForDocument();
          else if (typeof rt.retain === 'function') window.__abMuseRelease = rt.retain(); }
        let idle = false; try { idle = typeof rt.isIdle === 'function' && !!rt.isIdle(); } catch {}
        if (idle && typeof rt.prepare === 'function') { const r = rt.prepare(); if (r && r.catch) r.catch(() => {}); }
        return 'retained';
      }
      const init = window.__HATCH_GATEWAY_INIT__;
      if (typeof init === 'function') { const r = init(); if (r && r.catch) r.catch(() => {}); return 'init'; }
      if (g && typeof g === 'object') {
        for (const m of ['start', 'prepare', 'retain']) {
          if (typeof g[m] === 'function') { const r = g[m](); if (r && r.catch) r.catch(() => {}); }
        }
        return 'state-wake';
      }
      return 'no-globals';
    } catch (e) { return 'error:' + String(e && e.message || e).slice(0, 80); } })()`;
    await this.adapter.executeScript(tabId, expr).catch(() => {});
  }

  isDebuggerPaused(tabId) {
    return this.debuggerPaused.has(tabId);
  }

  persistDebuggerPauses(resume = null) {
    // Do not expose a resume in memory until its snapshot has committed. A
    // fresh cancellation during the write has a new identity and wins.
    const save = async () => {
      await this.loadState();
      if (resume && this.debuggerPaused.get(resume.tabId) !== resume.entry) return false;
      const snapshot = {};
      for (const [id, entry] of this.debuggerPaused) {
        if (id !== resume?.tabId) snapshot[id] = entry.site;
      }
      await this.adapter.sessionSet('abDebuggerPaused', snapshot);
      if (resume && this.debuggerPaused.get(resume.tabId) !== resume.entry) return false;
      if (resume) this.debuggerPaused.delete(resume.tabId);
      return true;
    };
    const write = this.debuggerPausePersist.then(save).catch(() => save());
    this.debuggerPausePersist = write.catch(() => {
      this.log('debugger pause state 保存失败，保留暂停状态并重试');
      if (this.pauseRetry == null) {
        this.pauseRetry = this.timers.setTimeout(() => {
          this.pauseRetry = null;
          this.persistDebuggerPauses(); // latest state only; never replay a resume
        }, 5000);
      }
    });
    return resume ? write : this.debuggerPausePersist;
  }

  pauseDebuggerTab(tabId, site) {
    if (!Number.isInteger(tabId)) return;
    this.debuggerPaused.set(tabId, { site: site || this.marks[tabId]?.site || null });
    this.persistDebuggerPauses();
    this.scheduleTabs();
  }

  async resumeDebuggerTab(tabId) {
    if (!Number.isInteger(tabId)) throw new ExtError('invalid_params', 'resumeDebuggerTab requires tabId');
    await this.loadState();
    const entry = this.debuggerPaused.get(tabId);
    if (!entry) return { tabId, resumed: false };
    const saved = await this.persistDebuggerPauses({ tabId, entry }).catch(() => false);
    if (!saved) throw new ExtError('internal', '未能保存恢复状态或暂停状态已改变，请重试');
    const { site } = entry;
    if (site) this.debugger.resetRecoveryCooldown(site);
    this.scheduleTabs();
    return { tabId, resumed: true, site };
  }

  async debuggerPausedTabs() {
    await this.loadState();
    return [...this.debuggerPaused].map(([tabId, { site }]) => ({ tabId, site }));
  }

  // Marks and claims share storage.session's lifetime: after an SW restart
  // both are restored before prune/claim decisions, so a prune arriving
  // before the hub re-claims cannot close the previous claim page. The load
  // promise is cached so concurrent callers cannot race a half-loaded state.
  loadState() {
    if (!this.stateLoading) {
      this.stateLoading = (async () => {
        try {
          this.marks = (await this.adapter.sessionGet('abTabs')) || {};
        } catch {
          this.marks = {};
        }
        try {
          const saved = (await this.adapter.sessionGet('abClaims')) || {};
          for (const [site, tabId] of Object.entries(saved)) {
            if (Object.prototype.hasOwnProperty.call(SITES, site)
              && Number.isInteger(tabId) && !this.claims.has(site)) {
              this.claims.set(site, tabId);
            }
          }
        } catch { /* claims stay empty; hub re-claims from tabs */ }
        const paused = (await this.adapter.sessionGet('abDebuggerPaused')) || {};
        for (const [id, site] of Object.entries(paused)) {
          const tabId = Number(id);
          if (Number.isInteger(tabId) && !this.debuggerPaused.has(tabId)) {
            this.debuggerPaused.set(tabId, { site: Object.hasOwn(SITES, site) ? site : null });
          }
        }
      })().catch((e) => {
        // No attachment on an unknown pause state. A transient storage error
        // must not leave the worker permanently stuck on a rejected promise.
        this.stateLoading = null;
        throw e;
      });
    }
    return this.stateLoading;
  }

  async loadMarks() {
    await this.loadState();
  }

  async saveClaims() {
    try {
      await this.adapter.sessionSet('abClaims', Object.fromEntries(this.claims));
    } catch (e) {
      this.log(`abClaims 保存失败：${e.message}`);
    }
  }

  async saveMarks() {
    try {
      await this.adapter.sessionSet('abTabs', this.marks);
    } catch (e) {
      this.log(`abTabs 保存失败：${e.message}`);
    }
  }

  async mark(tabId, site, url) {
    await this.loadMarks();
    this.marks[String(tabId)] = { site, url };
    await this.saveMarks();
  }

  async unmark(tabId) {
    await this.loadMarks();
    if (delete this.marks[String(tabId)]) await this.saveMarks();
  }

  claimedTabId(site) {
    return this.claims.get(site) ?? null;
  }

  // ---- startup health check (April 2026-12-25) ----
  // Plugin start must confirm the claim tab is actually usable, not
  // wait minutes for hub eval timeouts. But NOT unconditional
  // debugger attach on every SW recycle (infobar / DevTools
  // conflict): ordinary restart/reconnect/claim runs a short health
  // check only — tab state, bridge/observer generation+version
  // handshake (force re-inject replaces orphans from before an
  // update, adapter verifies both worlds), muse runtime ping.
  // Healthy => no attach. Failed/timeout => debugger lifecycle/
  // focus recovery + re-inject verify, reload only if still bad.
  // install/update/version-change forces the check even if this SW
  // lifetime already checked. Note: document_start probe hooks in
  // an unrefreshed page stay the old build until reload — reported
  // as probeNeedsReload, never silently claimed replaced.
  noteInstalled(reason) {
    this.pendingStartupReason = reason || 'update';
    this.startupChecked.clear();
  }

  scheduleStartupCheck(site, reason = 'claim') {
    if (!this.startupHealthCheck) return;
    const forced = this.pendingStartupReason;
    if (!forced && this.startupChecked.has(site)) return;
    this.startupChecked.add(site);
    if (forced) this.pendingStartupReason = null;
    this.observerInBackground(this.startupCheck(site, forced || reason));
  }

  async startupCheckAll(reason) {
    await this.loadState();
    for (const site of this.claims.keys()) this.scheduleStartupCheck(site, reason);
  }

  async museRuntimePing(tabId, timeoutMs = 2_500) {
    const expr = `(() => { try {
      const g = window.__hatchEarlyGatewayRuntimeState;
      const rt = (g && typeof g === 'object' && g.activeRuntime) || window.__abMuseRuntime || null;
      const snap = rt && typeof rt.getSnapshot === 'function' ? rt.getSnapshot() : null;
      return !!(snap && typeof snap.sendRequest === 'function');
    } catch { return false; } })()`;
    let timer = null;
    try {
      const outcome = await Promise.race([
        this.adapter.executeScript(tabId, expr),
        new Promise((_, reject) => {
          timer = this.timers.setTimeout(
            () => reject(new Error(`startup ping timeout after ${timeoutMs}ms`)), timeoutMs);
        }),
      ]);
      return outcome?.value === true
        ? { ok: true } : { ok: false, error: 'muse runtime not present' };
    } catch (e) {
      return { ok: false, error: e?.message || String(e) };
    } finally {
      if (timer != null) this.timers.clearTimeout(timer);
    }
  }

  // Real hark health: one bounded same-origin status REST call.
  // Observer injection succeeding in 9 ms proved only that injection
  // scripts ran; April's hark evals then hung 4-17 s while startup
  // had reported ok with ping=unknown. Auth failure is distinguished
  // so a logged-out page never enters debugger/reload loops.
  async harkPing(tabId, timeoutMs = 2_500) {
    const expr = `(async () => { try {
      const r = await fetch('/api/conversations/status', { credentials: 'same-origin' });
      if (r.status === 401 || r.status === 403) return { ok: false, auth: true, status: r.status };
      if (!r.ok) return { ok: false, status: r.status, error: 'hark status HTTP ' + r.status };
      const j = await r.json().catch(() => null);
      return j && typeof j === 'object'
        ? { ok: true, status: r.status }
        : { ok: false, status: r.status, error: 'hark status shape unrecognised' };
    } catch (e) { return { ok: false, error: String(e && e.message || e) }; } })()`;
    let timer = null;
    try {
      const outcome = await Promise.race([
        this.adapter.executeScript(tabId, expr),
        new Promise((_, reject) => {
          timer = this.timers.setTimeout(
            () => reject(new Error(`hark startup ping timeout after ${timeoutMs}ms`)), timeoutMs);
        }),
      ]);
      const v = outcome?.value;
      return v && typeof v === 'object' ? v : { ok: false, error: 'hark ping shape unrecognised' };
    } catch (e) {
      return { ok: false, error: e?.message || String(e) };
    } finally {
      if (timer != null) this.timers.clearTimeout(timer);
    }
  }

  async startupCheck(site, reason) {
    const started = this.now();
    const finish = (result, detail = {}) => {
      const entry = {
        result, reason, ms: Math.max(0, this.now() - started),
        extVersion: EXT_VERSION, generation: this.observerGeneration,
        probeNeedsReload: !!(this.probeEnabled
          && ['install', 'update', 'version_change'].includes(reason)),
        ...detail,
      };
      this.startupChecks[site] = entry;
      this.logEvent?.(result === 'ok' || result === 'recovered' ? 'info' : 'warn',
        'startup',
        `op=startup_check site=${site} result=${result} reason=${reason}`
        + ` ms=${entry.ms} ext=${EXT_VERSION}`
        + ` discarded=${detail.discarded ?? 'unknown'} frozen=${detail.frozen ?? 'unknown'} active=${detail.active ?? 'unknown'} lastAccessed=${detail.lastAccessed ?? 'unknown'}`
        + ` inject=${detail.inject ?? 'unknown'} ping=${detail.ping ?? 'unknown'}`
        + ` probe_needs_reload=${entry.probeNeedsReload}`
        + (detail.error ? ` error=${String(detail.error).slice(0, 120)}` : ''));
      return entry;
    };
    await this.loadState();
    const tabId = this.claims.get(site);
    if (tabId == null) return finish('no_claim');
    if (this.isDebuggerPaused(tabId)) {
      return finish('paused', { error: 'debugger_paused' });
    }
    const tab = await this.adapter.getTab(tabId).catch(() => null);
    if (!tab || siteForUrl(tab.url) !== site) return finish('tab_gone');
    const state = {
      discarded: !!tab.discarded, frozen: !!tab.frozen,
      active: !!tab.active, lastAccessed: tab.lastAccessed || 0,
    };
    // Force re-inject: new generation replaces orphaned bridge/
    // observer/probe from the previous build; adapter verifies
    // generation in both worlds, so inject=false is a real,
    // distinguishable injection failure.
    const inject = await this.ensureObserver(tabId, tab.url, { force: true });
    const pingOnce = (ms) => site === 'muse'
      ? this.museRuntimePing(tabId, ms) : this.harkPing(tabId, ms);
    const ping = state.discarded || state.frozen
      ? { ok: false, error: 'tab discarded/frozen' }
      : await pingOnce(2_500);
    if (inject && ping.ok) {
      return finish('ok', { ...state, inject, ping: 'ok' });
    }
    if (ping.auth) {
      // Logged out / forbidden: debugger wake cannot fix auth and
      // must not loop attach+reload against a login page.
      return finish('auth_failed', {
        ...state, inject, ping: 'auth', error: `hark status HTTP ${ping.status}`,
      });
    }
    // Unhealthy: debugger wake + re-inject/ping verify; the shared
    // recovery reloads under attach only if that probe still fails.
    let lastPing = ping;
    const probe = async () => {
      const t = await this.adapter.getTab(tabId).catch(() => null);
      if (!t || siteForUrl(t.url) !== site) return { ok: false, error: 'tab gone' };
      const reinjected = await this.ensureObserver(tabId, t.url, { force: true });
      if (!reinjected) return { ok: false, error: 'observer injection failed' };
      lastPing = await pingOnce(6_000);
      return lastPing;
    };
    const reload = async () => {
      await this.reloadDocument(site, tabId, 'startup');
    };
    const r = await this.debugger.recoverRuntime(site, tabId, {
      reason: STARTUP_RECOVERY_REASON, triggerCount: 1, probe, reload,
      current: () => this.claims.get(site) === tabId,
      tabState: async () => {
        const t = await this.adapter.getTab(tabId).catch(() => null);
        return t ? {
          discarded: !!t.discarded, frozen: !!t.frozen,
          active: !!t.active, lastAccessed: t.lastAccessed || 0,
        } : null;
      },
    });
    return finish(r.recovered ? 'recovered' : (!inject ? 'inject_failed' : 'failed'), {
      ...state, inject,
      ping: lastPing.ok ? 'ok' : (lastPing.auth ? 'auth' : 'failed'),
      error: r.error?.message || lastPing.error || ping.error,
    });
  }

  // ---- page-event observer (protocol §5, stage 4) ----
  // Injected into the claim tab only. Best effort throughout: the observer
  // is a hint path, hub polling calibrates, so an injection failure (tab
  // still loading, discarded, off-site) is logged, never fails the claim,
  // and the next document commit retries. Non-forced calls skip a tab
  // already injected at the same URL (hub re-issues claim after every tabs
  // event); a document commit forces re-injection because the document —
  // and the observer with it — was replaced even when the URL is unchanged
  // (reload). After an SW restart the map is empty, so the re-claim
  // re-injects with a fresh generation, replacing any orphaned bridge.
  //
  // Inject/stop/forget for one tab are serialised on a per-tab queue, in
  // invocation order (the enqueue itself is synchronous, so call order is
  // queue order): an inject that lands after a stop would otherwise leak
  // a live observer into a tab whose claim just ended, and a stop racing
  // an in-flight inject could be overwritten by the inject completing
  // after it. The claim is also re-checked when the queued inject
  // actually runs — a commit handler that checked the claim before a
  // release must not install into the now non-claim tab.
  enqueueObserver(tabId, op) {
    const prev = this.observerQueues.get(tabId) || Promise.resolve();
    const run = prev.then(op, op);
    const tail = run.catch(() => {});
    this.observerQueues.set(tabId, tail);
    tail.then(() => {
      if (this.observerQueues.get(tabId) === tail) this.observerQueues.delete(tabId);
    });
    return run;
  }

  // Hub-facing claim/open/release must not await observer work: execute-
  // Script defaults to document_idle, so injecting into a still-loading
  // document waits for load (muse cold load 2-6 s) and would blow the
  // §4 budgets (claim/release 5 s, open 15 s) for what is only a hint
  // path. Fire-and-forget instead; the per-tab queue keeps inject/stop
  // order, and the queued op re-checks the claim when it runs.
  // onDocumentCommitted (no hub budget) may still await.
  observerInBackground(op) {
    op.catch((e) => this.log(`观察器操作失败：${e.message}`));
  }

  ensureObserver(tabId, url, { force = false } = {}) {
    return this.enqueueObserver(tabId, async () => {
      await this.loadState();
      if (![...this.claims.values()].includes(tabId)) {
        // Claim ended (or never was) before this inject ran: never leak
        // an observer into a non-claim tab. If one is recorded as
        // installed there, stop it rather than just forgetting it.
        if (this.observerTabs.delete(tabId)) {
          await this.adapter.stopObserver(tabId, this.observerGeneration).catch(() => {});
        }
        return false;
      }
      if (!force && url && this.observerTabs.get(tabId) === url) return true;
      try {
        await this.adapter.injectObserver(tabId, this.observerGeneration,
          { probe: this.probeEnabled });
      } catch (e) {
        // Delete any previous record: a failed (forced) re-injection
        // must not leave status reporting the observer installed, and
        // must not let the same-URL skip block the next re-claim retry.
        this.observerTabs.delete(tabId);
        this.log(`观察器注入失败 tab ${tabId}：${e.message}`);
        return false;
      }
      // If the claim ended while injection was in flight, its stop/
      // forget is queued behind this op and cleans up after us.
      this.observerTabs.set(tabId, url || '');
      return true;
    });
  }

  stopObserver(tabId) {
    return this.enqueueObserver(tabId, async () => {
      this.cancelPendingPageEvent(tabId);
      this.observerTabs.delete(tabId);
      try {
        await this.adapter.stopObserver(tabId, this.observerGeneration);
      } catch {
        // No bridge listening: document already replaced or tab gone,
        // which means the observer is gone too.
      }
    });
  }

  // API probe toggle (background glue, storage.local apiProbeEnabled).
  // Enabling force-reinjects into current claim tabs so observation
  // starts immediately (a page reload additionally captures the
  // initial-load calls); disabling stops only the probe. Serialised
  // on the same per-tab queue as observer inject/stop.
  async setProbeEnabled(enabled) {
    const next = !!enabled;
    if (next === this.probeEnabled) return;
    this.probeEnabled = next;
    // document_start registration first: the next page load must hook
    // WebSocket construction before page scripts (muse locate probe).
    try { await this.adapter.setDocumentStartProbe?.(next); } catch (e) { this.log?.(`probe 注册失败：${e.message}`); }
    await this.loadState();
    const tabIds = [...new Set(this.claims.values())];
    if (next) {
      for (const tabId of tabIds) {
        this.observerInBackground(this.ensureObserver(tabId, this.observerTabs.get(tabId) || '', { force: true }));
      }
    } else {
      for (const tabId of tabIds) {
        this.observerInBackground(this.enqueueObserver(tabId, async () => {
          try {
            await this.adapter.stopProbe?.(tabId, this.observerGeneration);
          } catch { /* no bridge: probe already gone with the document */ }
        }));
      }
    }
  }

  // Bridge -> SW probe line. Only while enabled and only from a claim
  // tab; structure-only text (api-probe.js), logbook redaction runs in
  // logEvent. Flood cap: a page forging postMessages (or a chatty WS)
  // must not evict the whole diagnostic ring — 120 lines/minute max,
  // the probe itself already coalesces repeat shapes.
  // Phase 6 (v0.3.108): April refreshed, switched and SENT, but the
  // send line never landed — the reconnect/subscription flood had
  // exhausted the 120/min gate within seconds and the send was
  // silently dropped here. Send-class lines (chat.*/chats.*/session.*
  // sendRequest + result) and [store] hook/send diagnostics are now
  // exempt from the gate (and logbook eviction); non-claim lines no
  // longer consume the quota; the first drop in a window is reported
  // instead of silent.
  async onApiProbe(tabId, line) {
    if (!this.probeEnabled || typeof line !== 'string' || !line) return false;
    await this.loadState();
    if (![...this.claims.values()].includes(tabId)) return false;
    const priority = /\[store\] (sendRequest|send-miss|send-signal|gateway hooks|runtime|snapshot replaced|diag)|name=(chat\.|chats\.|session\.|sessions\.list)/.test(line);
    if (!priority) {
      const now = this.now();
      if (now - this.probeGate.windowStart >= 60_000) {
        this.probeGate = { windowStart: now, count: 0, reported: false };
      }
      if (this.probeGate.count >= 120) {
        if (!this.probeGate.reported && this.logEvent) {
          this.probeGate.reported = true;
          this.logEvent('info', 'api',
            '[locate] [store] diag probe-gate full (120/min): dropping non-priority probe lines this minute; chat.* exempt');
        }
        return false;
      }
      this.probeGate.count += 1;
    }
    if (this.logEvent) this.logEvent('info', 'api', line.slice(0, 500));
    return true;
  }

  // Tab closing/gone: no stop message to send, but the record delete
  // still queues behind any in-flight inject so the inject completing
  // afterwards cannot resurrect the record.
  forgetObserver(tabId) {
    return this.enqueueObserver(tabId, async () => {
      this.cancelPendingPageEvent(tabId);
      this.observerTabs.delete(tabId);
    });
  }

  cancelPendingPageEvent(tabId) {
    const gate = this.pageEventGates.get(tabId);
    if (!gate) return;
    gate.pendingKind = null;
    if (gate.timer != null) {
      this.timers.clearTimeout(gate.timer);
      gate.timer = null;
    }
  }

  // Bridge -> SW page event (background glue passes the authoritative
  // sender tab id). Only the current claim tab may emit, site is the
  // family name of that claim (protocol §5); anything else — a tab whose
  // claim just ended, a forged kind — is dropped. When the hub connection
  // is down sendEvent returns false and the event is dropped, not queued.
  //
  // Rate limit/merge first, synchronously, before any await: a page
  // script flooding forged postMessages must not pin the SW with
  // loadState/send churn or flood the hub. The leading event in each
  // 200 ms window reserves the slot immediately (so a same-tick flood
  // cannot all slip past an async check); further events merge into a
  // single trailing event (highest-priority kind) at the window edge,
  // re-validated against the claim when it fires. Coalesced events
  // return false (not sent yet); the trailing send is the delivery.
  async onPageEvent(tabId, kind) {
    if (!PAGE_KINDS.has(kind)) return false;
    const now = this.now();
    let gate = this.pageEventGates.get(tabId);
    if (!gate) {
      gate = { lastAt: -Infinity, pendingKind: null, timer: null };
      this.pageEventGates.set(tabId, gate);
    }
    if (now - gate.lastAt < PAGE_EVENT_MIN_INTERVAL_MS) {
      if (!gate.pendingKind
        || PAGE_KIND_PRIORITY[kind] > PAGE_KIND_PRIORITY[gate.pendingKind]) {
        gate.pendingKind = kind;
      }
      if (gate.timer == null) {
        const delay = PAGE_EVENT_MIN_INTERVAL_MS - (now - gate.lastAt);
        gate.timer = this.timers.setTimeout(() => {
          gate.timer = null;
          const pending = gate.pendingKind;
          gate.pendingKind = null;
          if (!pending) return;
          gate.lastAt = this.now();
          this.flushPageEvent(tabId, pending)
            .catch((e) => this.log(`page 事件转发失败：${e.message}`));
        }, delay);
      }
      return false;
    }
    gate.lastAt = now;
    return this.flushPageEvent(tabId, kind);
  }

  async flushPageEvent(tabId, kind) {
    await this.loadState();
    for (const [site, id] of this.claims) {
      if (id !== tabId) continue;
      if (kind === 'navigated') {
        // The observer reports SPA pathname changes; the same navigation
        // already went out as a `tab` navigated event (onHistoryState-
        // Updated), which the hub turns into page_event("navigated").
        // Drop the duplicate; only a navigation webNavigation somehow
        // missed reaches the hub through here. Dedupe is one-way: if the
        // route renders >200 ms before pushState, the observer event
        // arrives first and the hub sees navigated twice (the tab event
        // must be delivered, so it cannot be suppressed in return).
        // Harmless — console trailing-throttle merges, a fed peer just
        // re-reads once more.
        const recent = this.recentNav.get(tabId);
        if (recent && this.now() - recent.at < 1000) return false;
      }
      return this.sendEvent('page', { site, kind });
    }
    return false;
  }

  // webNavigation.onCommitted (background glue): a new document replaced
  // the old one, so report the navigation and re-inject the observer into
  // the claim tab. Kept separate from onTabNavigated's dedupe: onUpdated
  // may report the URL before commit, and injecting then would land in
  // the dying document.
  async onDocumentCommitted(tabId, url) {
    await this.onTabNavigated(tabId, url, { phase: 'committed' });
    await this.loadState();
    for (const [site, id] of this.claims) {
      if (id === tabId && siteForUrl(url) === site) {
        await this.ensureObserver(tabId, url, { force: true });
      }
    }
  }

  async requireClaimedTab(site, context = null) {
    requireSite(site);
    await this.loadState();
    let tabId = this.claims.get(site);
    if (tabId == null && this.claimWaitMs > 0) {
      // Claim race self-heal (April 2026-12-25 h-1): hub register-time
      // probes can reach the extension a tick before its claim frame.
      // Wait briefly for the claim instead of erroring not_claimed;
      // the hub also gates on claim confirmation now.
      const deadline = Date.now() + this.claimWaitMs;
      while (tabId == null && Date.now() < deadline && !context?.abandoned) {
        await new Promise((r) => setTimeout(r, 25));
        tabId = this.claims.get(site);
      }
      if (context?.diag) context.diag.claimWaited = true;
    }
    if (tabId == null) throw new ExtError('not_claimed', `no claim for site ${site}`);
    const tab = await this.adapter.getTab(tabId);
    if (!tab || siteForUrl(tab.url) !== site) {
      await this.dropClaim(site, tabId, { detachReason: tab ? 'release' : 'tab_gone' });
      throw new ExtError('tab_gone', `claimed tab for ${site} is gone`);
    }
    if (context?.diag) {
      context.diag.discarded = !!tab.discarded;
      context.diag.frozen = !!tab.frozen;
      context.diag.active = !!tab.active;
      context.diag.lastAccessed = tab.lastAccessed || 0;
    }
    return tab;
  }

  // Single path for ending a claim (protocol §3/§5): clear the claim and
  // mark first (so the removeTab-triggered onTabRemoved cannot double-emit),
  // restore autoDiscardable when the page stays open, then emit `tab closed`
  // with the last marked URL. Used by close/close_tab/open-fresh, claim
  // switching, off-site navigation and vanished claim tabs alike.
  async dropClaim(site, tabId, { close = false, emitClosed = true, detachReason = 'release' } = {}) {
    await this.loadState();
    const lastUrl = this.marks[String(tabId)]?.url || '';
    // Clear claim and mark before detaching/stopping: a queued observer
    // inject re-checking the claim then cannot install into this tab,
    // prune cannot close the page mid-release (no mark), and the
    // removeTab-triggered onTabRemoved cannot double-emit. The claim may
    // already be gone from the map (synchronously invalidated by a
    // navigation event, P0-6); persist either way so storage cannot
    // resurrect it on the next SW start.
    if (this.claims.get(site) === tabId) this.claims.delete(site);
    await this.saveClaims();
    await this.unmark(tabId);
    // Ending a claim ends its debugger session too (refs die with it, §6),
    // and stops the page observer unless the tab itself is closing (§5).
    await this.debugger.detachSite(site, detachReason);
    if (!close) this.observerInBackground(this.stopObserver(tabId));
    else this.observerInBackground(this.forgetObserver(tabId));
    if (close) {
      await this.adapter.removeTab(tabId).catch(() => {});
    } else {
      await this.setAutoDiscardable(tabId, true);
      await this.adapter.updateTab(tabId, { pinned: false }).catch(() => {});
    }
    if (emitClosed) {
      this.sendEvent('tab', { site, tabId, change: 'closed', url: lastUrl });
    }
  }

  // ---- tabs event (protocol §5) ----

  async tabsPayload() {
    await this.loadMarks();
    const tabs = await this.adapter.listTabs();
    return tabs
      .filter((t) => siteForUrl(t.url))
      .map((t) => ({
        tabId: t.id,
        url: t.url,
        title: t.title || '',
        favIconUrl: t.favIconUrl || '',
        active: !!t.active,
        discarded: !!t.discarded,
        frozen: !!t.frozen,
        autoDiscardable: t.autoDiscardable !== false,
        lastAccessed: t.lastAccessed || 0,
        marked: Object.prototype.hasOwnProperty.call(this.marks, String(t.id)),
        ...(this.isDebuggerPaused(t.id) ? { debuggerPaused: true } : {}),
      }))
      .sort((a, b) => a.tabId - b.tabId);
  }

  async sendTabs(force = false) {
    const tabs = await this.tabsPayload();
    const json = JSON.stringify(tabs);
    if (!force && json === this.lastTabsJson) return false;
    this.lastTabsJson = json;
    return this.sendEvent('tabs', { tabs });
  }

  // 500 ms trailing-edge merge; identical content is not resent (§5).
  scheduleTabs() {
    if (this.tabsTimer != null) this.timers.clearTimeout(this.tabsTimer);
    this.tabsTimer = this.timers.setTimeout(() => {
      this.tabsTimer = null;
      this.sendTabs().catch((e) => this.log(`tabs 上报失败：${e.message}`));
    }, TABS_THROTTLE_MS);
  }

  // Called by the adapter glue for tab lifecycle changes. Returns nothing;
  // claim-tab close/navigation also emits the `tab` event (§5).
  async onTabRemoved(tabId) {
    // Synchronous debugger invalidation first (P0-6): an in-flight
    // primitive must see the session dead before its next await resumes,
    // not after the async claim cleanup below.
    this.debugger.onTabRemoved(tabId);
    this.debugger.detachChecks.delete(tabId);
    // Not awaited: the forget queues behind any in-flight inject, which
    // may be waiting on document_idle; claim cleanup must not wait on it.
    this.observerInBackground(this.forgetObserver(tabId));
    this.cancelPendingPageEvent(tabId);
    this.pageEventGates.delete(tabId);
    this.recentNav.delete(tabId);
    await this.loadState();
    if (this.debuggerPaused.delete(tabId)) await this.persistDebuggerPauses();
    let wasClaim = false;
    for (const [site, id] of [...this.claims]) {
      if (id === tabId) {
        wasClaim = true;
        await this.dropClaim(site, tabId, { detachReason: 'tab_gone' });
      }
    }
    if (!wasClaim) await this.unmark(tabId);
    this.scheduleTabs();
  }

  // User manually focused a muse/hark tab that is not the claim: tell the
  // hub so it can take over that tab (multi-tab semantics: one claim per
  // site, manual focus wins). Claim tab activation is a no-op (the session stays, see below).
  async onTabActivated(tabId) {
    this.scheduleTabs();
    try {
      const tab = await this.adapter.getTab(tabId);
      const site = tab?.url ? siteForUrl(tab.url) : null;
      if (!site) return;
      await this.loadState();
      if (this.claims.get(site) === tabId) {
        // The user is looking at the claimed page. Its debugger session stays (0.4.46, hub's permanent
        // keep): detaching here removed the automation banner for as long as the user looked and put it
        // back with the next recovery — the attach/detach cycle shifts the page layout, which the user
        // prefers the permanent banner over.
        return;
      }
      this.sendEvent('tab', { site, tabId, change: 'activated', url: tab.url });
    } catch { /* tab gone mid-activation */ }
  }

  // Synchronous claim invalidation for an off-site document navigation
  // (P0-6): drop the claim from the in-memory map in the event handler
  // tick, so a primitive resuming after this point cannot pass a claim
  // check against it. Persistence, unmarking, observer stop and the
  // `tab closed` event stay with the async dropClaim cleanup. Returns
  // the site whose claim was dropped, or null (not a claim tab, still
  // on-site, or claims not loaded yet after an SW restart — the async
  // path rechecks after loadState in that case).
  invalidateClaimSync(tabId, url) {
    for (const [site, id] of this.claims) {
      if (id === tabId && siteForUrl(url) !== site) {
        this.claims.delete(site);
        return site;
      }
    }
    return null;
  }

  // Async half of an off-site navigation whose claim/session were
  // already invalidated synchronously: report it, clear the recovery
  // cooldown, and run the regular claim cleanup exactly once.
  async finishOffSiteNavigation(site, tabId, url) {
    this.sendEvent('tab', { site, tabId, change: 'navigated', url });
    this.debugger.resetRecoveryCooldown(site);
    await this.dropClaim(site, tabId);
    this.scheduleTabs();
  }

  // webNavigation.onBeforeNavigate (background glue, frame 0): the
  // earliest navigation signal, target URL known before the document is
  // replaced. Generation bump + session kill + claim invalidation all
  // happen synchronously in this tick (P0-6); only the claim cleanup is
  // async. A navigation that is then canceled (user stops it, server
  // error) still drops the claim/session — fail-closed, the hub
  // re-claims from the tabs event and the next primitive re-attaches.
  async onBeforeNavigate(tabId, url) {
    this.debugger.noteNavigation(tabId, url, { phase: 'before' });
    const droppedSite = this.invalidateClaimSync(tabId, url);
    if (droppedSite) {
      await this.finishOffSiteNavigation(droppedSite, tabId, url);
      return;
    }
    // Claim may only exist in storage (SW just restarted on this very
    // event): recheck once loaded. In-site navigations need nothing
    // here — onUpdated/onCommitted report them as before.
    await this.loadState();
    const lateSite = this.invalidateClaimSync(tabId, url);
    if (lateSite) await this.finishOffSiteNavigation(lateSite, tabId, url);
  }

  async onTabNavigated(tabId, url, { sameDocument = false, phase = 'updated' } = {}) {
    // Synchronous prologue (P0-6), before dedupe and before any await:
    // bump the navigation generation, clear refs / kill an off-site
    // session, and drop an off-site claim from the map. Dedupe below
    // only merges the hub `tab` event, never this invalidation — a
    // same-document (pushState) report may have landed first and kept
    // refs, and the document navigation deduped against it still
    // replaced the document those refs pointed into (noteNavigation
    // bumps for it because the pushState report recorded no entry).
    // Same-document navigation itself bumps nothing: backendDOMNodeIds
    // stay valid, and muse/hark switch threads that way constantly —
    // invalidating there would stale_ref legitimate snap->click flows.
    this.debugger.noteNavigation(tabId, url, { sameDocument, phase });
    const droppedSite = sameDocument ? null : this.invalidateClaimSync(tabId, url);
    // tabs.onUpdated and webNavigation.onCommitted both report the same
    // document navigation; emit one `tab` event for it.
    const now = this.now();
    // Prune expired dedupe entries: the map is only useful inside its
    // 1 s window and must not grow one entry per tab forever.
    for (const [id, entry] of this.recentNav) {
      if (now - entry.at >= 1000) this.recentNav.delete(id);
    }
    const recent = this.recentNav.get(tabId);
    if (recent && recent.url === url && now - recent.at < 1000) {
      this.scheduleTabs();
      // A deduped report can still be the first to see the claim
      // off-site (claims loaded between reports): cleanup still runs.
      if (droppedSite) await this.finishOffSiteNavigation(droppedSite, tabId, url);
      return;
    }
    this.recentNav.set(tabId, { url, at: now });
    if (droppedSite) {
      await this.finishOffSiteNavigation(droppedSite, tabId, url);
      return;
    }
    await this.loadState();
    for (const [site, id] of [...this.claims]) {
      if (id === tabId) {
        this.sendEvent('tab', { site, tabId, change: 'navigated', url });
        // New document = new runtime situation: the recovery cooldown must not block the post-landing
        // boot (see debugger.resetRecoveryCooldown). Same-document (pushState) keeps it.
        if (!sameDocument) this.debugger.resetRecoveryCooldown(site);
        if (siteForUrl(url) !== site) {
          // Navigated off-site, claim only visible after loadState
          // (SW restart): the claim no longer points at this site.
          this.claims.delete(site);
          await this.dropClaim(site, tabId);
        } else {
          await this.mark(tabId, site, url);
        }
      }
    }
    this.scheduleTabs();
  }

  // ---- claim / release / open / close / prune (protocol §3) ----

  async claim({ site, tabId }) {
    requireSite(site);
    await this.loadState();
    if (!Number.isInteger(tabId)) throw new ExtError('invalid_params', 'claim requires tabId');
    const tab = await this.adapter.getTab(tabId);
    if (!tab) throw new ExtError('tab_gone', `tab ${tabId} does not exist`);
    if (siteForUrl(tab.url) !== site) {
      throw new ExtError('invalid_params', `tab ${tabId} is not a ${site} page`);
    }
    this.debugger.assertNotPaused(tabId);
    const previous = this.claims.get(site);
    if (previous === tabId) {
      // Idempotent no-op (protocol §3): hub re-issues claim after every tabs
      // event; do not re-mark or flap autoDiscardable. Still ensure the
      // observer: after an SW restart this re-claim is what restores it
      // (skipped when already injected at this URL).
      if (this.startupHealthCheck) this.scheduleStartupCheck(site, 'claim');
      else this.observerInBackground(this.ensureObserver(tabId, tab.url));
      return { site, tabId };
    }
    if (previous != null) await this.dropClaim(site, previous);
    this.debugger.assertNotPaused(tabId);
    this.claims.set(site, tabId);
    await this.saveClaims();
    await this.mark(tabId, site, tab.url);
    await this.setAutoDiscardable(tabId, false);
    await this.adapter.updateTab(tabId, { pinned: true }).catch(() => {});
    if (this.startupHealthCheck) this.scheduleStartupCheck(site, 'claim');
    else this.observerInBackground(this.ensureObserver(tabId, tab.url));
    this.scheduleTabs();
    return { site, tabId };
  }

  async release({ site }) {
    requireSite(site);
    await this.loadState();
    const tabId = this.claims.get(site);
    if (tabId != null) {
      // Hub-initiated: no `tab closed` event, hub already knows.
      await this.dropClaim(site, tabId, { emitClosed: false });
      this.scheduleTabs();
    }
    return {};
  }

  async open({ site, url, active, fresh, restoreWindow }) {
    requireSite(site);
    if (typeof url !== 'string' || siteForUrl(url) !== site) {
      throw new ExtError('invalid_params', `open url is not a ${site} page`);
    }
    await this.loadState();
    const existingId = this.claims.get(site);
    if (existingId != null && !fresh) {
      const existing = await this.adapter.getTab(existingId);
      if (existing && siteForUrl(existing.url) === site) {
        this.debugger.assertNotPaused(existingId);
        this.observerInBackground(this.ensureObserver(existingId, existing.url));
        if (restoreWindow) await this.adapter.restoreWindow(existing.windowId);
        return { tabId: existingId };
      }
      await this.dropClaim(site, existingId);
    }
    if (existingId != null && fresh) {
      this.debugger.assertNotPaused(existingId);
      await this.dropClaim(site, existingId, { close: true });
    } else if (!fresh) {
      // Reuse a candidate already showing the exact URL instead of opening a
      // duplicate (protocol §3).
      const tabs = await this.adapter.listTabs();
      const match = tabs.find((t) => t.url === url);
      if (match) {
        await this.claim({ site, tabId: match.id });
        if (restoreWindow) await this.adapter.restoreWindow(match.windowId);
        return { tabId: match.id };
      }
    }
    const tab = await this.adapter.createTab({ url, active: active ?? false });
    // Mark + claim immediately so prune can never race a fresh page (§3).
    this.claims.set(site, tab.id);
    await this.saveClaims();
    await this.mark(tab.id, site, url);
    await this.setAutoDiscardable(tab.id, false);
    await this.adapter.updateTab(tab.id, { pinned: true }).catch(() => {});
    // No immediate inject: a fresh tab is still on about:blank, so it
    // would only log a failure; onDocumentCommitted injects once the
    // real document lands.
    if (restoreWindow) await this.adapter.restoreWindow(tab.windowId);
    this.scheduleTabs();
    return { tabId: tab.id };
  }

  async close({ site }) {
    requireSite(site);
    await this.loadState();
    const tabId = this.claims.get(site);
    if (tabId == null) return {};
    await this.dropClaim(site, tabId, { close: true });
    this.scheduleTabs();
    return {};
  }

  async closeTab({ tabId }) {
    if (!Number.isInteger(tabId)) throw new ExtError('invalid_params', 'close_tab requires tabId');
    const tab = await this.adapter.getTab(tabId);
    if (!tab) return {}; // idempotent
    if (!siteForUrl(tab.url)) {
      throw new ExtError('invalid_params', 'close_tab only closes muse/hark pages');
    }
    await this.loadState();
    let wasClaim = false;
    for (const [site, id] of [...this.claims]) {
      if (id === tabId) {
        wasClaim = true;
        await this.dropClaim(site, tabId, { close: true });
      }
    }
    if (!wasClaim) {
      await this.unmark(tabId);
      await this.adapter.removeTab(tabId);
    }
    this.scheduleTabs();
    return {};
  }

  async prune({ site }) {
    requireSite(site);
    // Restores persisted claims too: after an SW restart the previous
    // connection's claim page is still protected even if prune arrives
    // before the hub re-claims.
    await this.loadState();
    const claimId = this.claims.get(site);
    let closed = 0;
    for (const [idText, mark] of Object.entries(this.marks)) {
      const tabId = Number(idText);
      if (mark.site !== site || tabId === claimId) continue;
      const tab = await this.adapter.getTab(tabId);
      if (!tab) {
        await this.unmark(tabId);
        continue;
      }
      // Only ever close pages we marked, still on this site (§3). A page the
      // user navigated elsewhere is unmarked, never closed.
      if (siteForUrl(tab.url) !== site) {
        await this.unmark(tabId);
        continue;
      }
      await this.unmark(tabId);
      await this.adapter.removeTab(tabId).catch(() => {});
      closed += 1;
    }
    if (closed) this.scheduleTabs();
    return { closed };
  }

  async setAutoDiscardable(tabId, value) {
    try {
      await this.adapter.updateTab(tabId, { autoDiscardable: value });
      // Verify it stuck: Vivaldi's own hibernation may ignore the
      // Chromium flag, and silent failure looked exactly like tab
      // sleep (April 2026-12-25). Log the read-back once per claim.
      const tab = await this.adapter.getTab(tabId).catch(() => null);
      if (tab && (tab.autoDiscardable !== false) !== value) {
        this.logEvent?.('warn', 'tabs',
          `autoDiscardable=${value} 未生效 tab ${tabId}（读回 ${tab.autoDiscardable}，discarded=${!!tab.discarded} frozen=${!!tab.frozen}）`);
      }
    } catch {
      // Best effort: some browsers reject it for pinned/visible tabs.
    }
  }

  // Eval into a discarded (hibernated) tab hangs to cap: executeScript
  // never runs. Detect and reload-wake first; frozen tabs still run
  // scripts on message/eval, so only discarded needs the reload.
  async wakeIfDiscarded(site, tab, context) {
    if (!tab.discarded) return tab;
    this.debugger.assertNotPaused(tab.id);
    this.logEvent?.('warn', 'tabs',
      `${site} tab ${tab.id} 已休眠（discarded，autoDiscardable=${tab.autoDiscardable} frozen=${!!tab.frozen}），reload 唤醒`);
    await this.reloadDocument(site, tab.id, 'discarded', true, context);
    this.observerInBackground(this.ensureObserver(tab.id, tab.url, { force: true }));
    return (await this.adapter.getTab(tab.id)) || tab;
  }

  // Keep one tab per site open (April 2026-12-25): if muse/hark has no
  // tab at all, open its home page in the background and claim it.
  // Called by background glue only while paired (token present, not
  // paused) — on connect, on the 1-minute alarm, and after a tab
  // removal. Per-site cooldown so a page that immediately redirects
  // off-site (login) or a user repeatedly closing cannot loop opens.
  async ensureSiteTabs() {
    if (this.ensuringTabs) return this.ensuringTabs;
    this.ensuringTabs = (async () => {
      await this.loadState();
      const homes = { muse: 'https://muse.ai/', hark: 'https://hark.com/chat' };
      const tabs = await this.adapter.listTabs();
      // Re-pin claim tabs (user may have unpinned; pre-pin claims too).
      for (const tabId of this.claims.values()) {
        const t = tabs.find((x) => x.id === tabId);
        if (t && !t.pinned) await this.adapter.updateTab(tabId, { pinned: true }).catch(() => {});
      }
      for (const [site, url] of Object.entries(homes)) {
        if (tabs.some((t) => siteForUrl(t.url) === site)) continue;
        const last = this.ensureCooldown?.get(site) || 0;
        if (this.now() - last < 10_000) continue;
        (this.ensureCooldown ??= new Map()).set(site, this.now());
        try {
          await this.open({ site, url, active: false });
          this.logEvent?.('info', 'tabs', `${site} 无标签页，已自动打开并 claim`);
        } catch (e) {
          this.logEvent?.('warn', 'tabs', `${site} 自动打开失败：${e.message}`);
        }
      }
    })().finally(() => { this.ensuringTabs = null; });
    return this.ensuringTabs;
  }

  // ---- eval / navigate / reload / status (protocol §4) ----

  async eval({ site, expression }, context) {
    if (typeof expression !== 'string' || !expression) {
      throw new ExtError('invalid_params', 'eval requires expression');
    }
    if (context?.diag) {
      const m = /"op"\s*:\s*"([a-z_]+)"/.exec(expression);
      context.diag.evalOp = m ? m[1] : (expression.includes('readyState') ? 'readyState' : 'eval');
    }
    throwIfAbandoned(context, 'eval');
    const claimed = await this.requireClaimedTab(site, context);
    throwIfAbandoned(context, 'eval');
    const wasDiscarded = !!claimed.discarded;
    const tab = await this.wakeIfDiscarded(site, claimed, context);
    // The wake reload itself takes seconds; re-check so a (write) expression
    // never starts for a request the hub already gave up on (P0-5).
    throwIfAbandoned(context, 'eval');
    let outcome;
    try {
      try {
        outcome = await this.raceEval(tab.id, this.adapter.executeScript(tab.id, expression), context);
      } catch (e) {
        // Discarded-wake race: the reload navigation interrupts the
        // first eval before it runs in the new document. Retry once
        // instead of surfacing 'eval interrupted' (April 2026-12-25) —
        // read-only expressions only: a write interrupted mid-flight
        // may already have landed, and repeating it could duplicate
        // the message (P0-5). Abandoned requests never retry either.
        if (!wasDiscarded || !/interrupted by navigation/i.test(e?.message || '')
          || !isReadOnlyEval(expression) || context?.abandoned) throw e;
        await new Promise((r) => setTimeout(r, 800));
        throwIfAbandoned(context, 'eval');
        outcome = await this.raceEval(tab.id, this.adapter.executeScript(tab.id, expression), context);
      }
    } catch (e) {
      if (e?.via) this.evalVia[site] = e.via;
      const classified = classifyEvalFailure(e);
      if (/cannot access contents of the page|missing host permission|cannot access a chrome/i.test(classified.message)) {
        // Self-heal the claim so the next call re-opens/re-claims a
        // real site tab instead of repeating the host-permission error.
        await this.dropClaim(site, tab.id, { detachReason: 'tab_gone' }).catch(() => {});
        this.scheduleTabs();
      }
      throw classified;
    }
    if (outcome?.via) this.evalVia[site] = outcome.via;
    return { value: serializeEvalResult(outcome?.value) };
  }

  // An eval whose page navigates mid-flight (chat switch, reload, discard)
  // may never settle: the nonce path awaits a resolve in the destroyed
  // context, and executeScript itself can hang on a discarded tab. Race it
  // against navigation (500 ms grace for click-evals that return as the SPA
  // route changes) and the dispatch abort signal, so one hung eval cannot
  // stall the site queue for the full method cap.
  raceEval(tabId, promise, context) {
    return new Promise((resolve, reject) => {
      let done = false, grace = null, unsub = null;
      const finish = (fn, v) => {
        if (done) return; done = true;
        if (grace) clearTimeout(grace);
        if (unsub) { try { unsub(); } catch { /* ignore */ } }
        fn(v);
      };
      promise.then((v) => finish(resolve, v), (e) => finish(reject, e));
      if (typeof this.adapter.onNavigate === 'function') {
        unsub = this.adapter.onNavigate(tabId, () => {
          if (grace || done) return;
          grace = setTimeout(() => finish(reject,
            new ExtError('internal', 'eval interrupted by navigation (target closed)')), 500);
        });
      }
      const signal = context?.signal;
      if (signal) {
        if (signal.aborted) finish(reject, new ExtError('timeout', 'eval abandoned by hub deadline'));
        else signal.addEventListener?.('abort', () =>
          finish(reject, new ExtError('timeout', 'eval abandoned by hub deadline')), { once: true });
      }
    });
  }

  async navigate({ site, url, mode }, context) {
    if (typeof url !== 'string' || siteForUrl(url) !== site) {
      throw new ExtError('invalid_params', `navigate url is not a ${site} page`);
    }
    throwIfAbandoned(context, 'navigate');
    const tab = await this.requireClaimedTab(site, context);
    throwIfAbandoned(context, 'navigate');
    this.debugger.invalidateRefs(tab.id);
    // SPA-first: clicking the page's own anchor for the target path lets the
    // site router switch in place (what a sidebar click does) instead of a
    // full document reload via tabs.update, which reboots the app and makes
    // data loading visibly slow. Only an existing anchor qualifies — a
    // synthetic anchor or bare pushState+popstate is not reliably routed
    // (pushState changes the URL even when the router ignores it, which
    // would fake landing). No anchor / no landing => full navigation,
    // the last-resort path with the reload cost.
    const spa = await this.trySpaNavigate(tab, url, context).catch((e) => {
      // Abandoned is not "SPA failed": falling through to a full
      // navigation would land a stale switch the hub timed out (P0-5).
      if (context?.abandoned) throw e;
      return null;
    });
    if (spa) return { url: spa, via: 'spa' };
    throwIfAbandoned(context, 'navigate');
    // mode "spa" (hub, 2026-12-26): no anchor for the target — push the route
    // and fire popstate, which is how back/forward reaches a router; the
    // document (and muse's gateway runtime) survives, so the hub needs no
    // debugger boot afterwards. The hub verifies the VIEW switched through
    // the page store and falls back to a full navigation if it did not.
    if (mode === 'spa') {
      const target = new URL(url);
      const current = await this.adapter.getTab(tab.id);
      throwIfAbandoned(context, 'navigate');
      if (current?.url && new URL(current.url).origin === target.origin) {
        const pushed = await this.adapter.executeScript(tab.id, `(() => {
          const path = ${JSON.stringify(target.pathname + target.search)};
          if (location.pathname + location.search === path) return 'same';
          history.pushState({}, '', path);
          window.dispatchEvent(new PopStateEvent('popstate', { state: history.state }));
          return 'pushed';
        })()`).catch(() => null);
        if (pushed?.value === 'pushed' || pushed?.value === 'same') {
          const t = await this.adapter.getTab(tab.id);
          return { url: t?.url || url, via: 'spa-push' };
        }
      }
    }
    throwIfAbandoned(context, 'navigate');
    const committed = this.adapter.waitNavigation(tab.id, NAV_SOFT_TIMEOUT_MS);
    await this.adapter.updateTab(tab.id, { url });
    const landed = await committed;
    const current = await this.adapter.getTab(tab.id);
    return { url: landed || current?.url || url, via: 'full' };
  }

  async trySpaNavigate(tab, url, context) {
    throwIfAbandoned(context, 'navigate');
    const target = new URL(url);
    const current = await this.adapter.getTab(tab.id);
    throwIfAbandoned(context, 'navigate');
    if (!current?.url || new URL(current.url).origin !== target.origin) return null;
    if (new URL(current.url).pathname === target.pathname) return current.url;
    const expr = `(() => { const want = ${JSON.stringify(target.pathname)};
      const a = [...document.querySelectorAll('a[href]')].find((x) => { try { return new URL(x.href).pathname === want; } catch { return false; } });
      if (!a) return '';
      a.click();
      return a.href; })()`;
    // The anchor click is page-local and instant when the page is alive;
    // a hung/discarded page must not hold navigate (and the site queue
    // behind it) for the full method cap — cap the attempt, then fall
    // through to full navigation which revives the tab.
    const outcome = await Promise.race([
      this.adapter.executeScript(tab.id, expr),
      new Promise((r) => this.timers.setTimeout(() => r(null), 2_500)),
    ]);
    // The click may still land late from the raced-out script, but an
    // abandoned navigate must not proceed to any further step.
    throwIfAbandoned(context, 'navigate');
    if (typeof outcome?.value !== 'string' || !outcome.value) return null;
    // Router landing: poll the tab URL briefly (SPA route change is fast;
    // a full reload here would mean the anchor was not router-intercepted,
    // which still lands — via the document, accepted as landed).
    for (let i = 0; i < 30; i++) {
      throwIfAbandoned(context, 'navigate');
      await new Promise((r) => this.timers.setTimeout(r, 100));
      const t = await this.adapter.getTab(tab.id);
      if (t?.url && new URL(t.url).pathname === target.pathname) return t.url;
    }
    return null;
  }

  // Every automatic document reload checks the live claim and the current
  // browser tab, not the possibly minutes-old state of the previous probe.
  async reloadDocument(site, expectedId, reason, skipIfActive = true, context = null) {
    throwIfAbandoned(context, 'reload');
    const tab = await this.requireClaimedTab(site, context);
    throwIfAbandoned(context, 'reload');
    const id = tab.id;
    if ((expectedId != null && id !== expectedId) || this.claims.get(site) !== id) {
      throw new ExtError('claim_changed', 'claim changed before reload');
    }
    this.debugger.assertNotPaused(id);
    if (skipIfActive && tab.active !== false) {
      throw new ExtError('tab_active', 'automatic reload requires a confirmed background tab');
    }
    const fields = `op=page_reload site=${site} tab=${id} reason=${reason}`;
    const start = this.now();
    this.logEvent?.('info', 'tabs', `${fields} result=start`);
    let issued = false;
    try {
      this.debugger.invalidateRefs(id);
      const committed = this.adapter.waitNavigation(id, NAV_SOFT_TIMEOUT_MS);
      await this.adapter.reloadTab(id);
      issued = true;
      return { id, url: (await committed) || (await this.adapter.getTab(id))?.url || tab.url };
    } finally {
      this.logEvent?.(issued ? 'info' : 'warn', 'tabs',
        `${fields} result=${issued ? 'issued' : 'failed'} ms=${Math.max(0, this.now() - start)}`);
    }
  }

  async reload({ site, expectedTabId, skipIfActive = false }, context) {
    const { url } = await this.reloadDocument(site, expectedTabId, 'hub_request', skipIfActive, context);
    return { url };
  }

  // Debugger sleep fallback (protocol §4 recover_runtime): muse/hark,
  // exact hub-proven sleep reasons only. The probe expressions are the
  // hub's canonical site api ping; this layer only bounds and parses.
  async recoverRuntime(params, context) {
    const { site, reason, triggerCount, probeExpression, probeAfterReloadExpression } = params || {};
    if (!['muse', 'hark'].includes(site) || !RUNTIME_RECOVERY_REASONS.has(reason)
      || typeof probeExpression !== 'string' || !probeExpression
      || typeof probeAfterReloadExpression !== 'string' || !probeAfterReloadExpression) {
      throw new ExtError('invalid_params', 'recover_runtime requires muse/hark, a proven sleep reason and probe expressions');
    }
    const tab = await this.requireClaimedTab(site, context);
    if ((params.expectedTabId != null && params.expectedTabId !== tab.id) || this.claims.get(site) !== tab.id) {
      throw new ExtError('claim_changed', 'claim changed before recovery');
    }
    this.debugger.assertNotPaused(tab.id);
    const tabState = async () => {
      const t = await this.adapter.getTab(tab.id).catch(() => null);
      return t ? {
        discarded: !!t.discarded, frozen: !!t.frozen, active: t.active ?? null,
        lastAccessed: t.lastAccessed || 0,
      } : null;
    };
    const probe = async (phase) => {
      const expression = phase === 'probe_after_reload'
        ? probeAfterReloadExpression : probeExpression;
      let timer = null;
      try {
        const outcome = await Promise.race([
          this.adapter.executeScript(tab.id, expression),
          new Promise((_, reject) => {
            timer = this.timers.setTimeout(
              () => reject(new Error('runtime probe timeout after 12000ms')), 12_000);
          }),
        ]);
        let value = outcome?.value;
        if (typeof value === 'string') {
          try { value = JSON.parse(value); } catch { /* non-JSON is not ok */ }
        }
        return value?.ok === true
          ? { ok: true }
          : { ok: false, error: value?.error || 'site runtime probe not ok' };
      } catch (e) {
        return { ok: false, error: e?.message || String(e) };
      } finally {
        if (timer != null) this.timers.clearTimeout(timer);
      }
    };
    const reload = async () => {
      await this.reloadDocument(site, tab.id, 'recovery_probe_failed', true, context);
      this.observerInBackground(this.ensureObserver(tab.id, tab.url, { force: true }));
      const current = await this.adapter.getTab(tab.id).catch(() => null);
      if (!current || siteForUrl(current.url) !== site) {
        throw new ExtError('tab_gone', `claimed tab for ${site} is gone after recovery reload`);
      }
    };
    return this.debugger.recoverRuntime(site, tab.id, {
      reason,
      triggerCount: Number.isSafeInteger(triggerCount) ? triggerCount : 0,
      probe,
      reload,
      tabState,
      abandoned: () => !!context?.abandoned,
      current: () => this.claims.get(site) === tab.id,
      // hub: keep the recovered hidden tab attached (focus emulation on) for this long (protocol §4, 0.4.40)
      keepAttachedMs: Number.isSafeInteger(params?.keepAttachedMs) ? Math.max(0, params.keepAttachedMs) : 0,
      // hub (ext 0.4.42): proactive re-attach after a hub restart must not put the automation banner on a
      // tab the user is looking at; skipped with stage=tab_active, nothing attached.
      skipIfActive: params?.skipIfActive === true,
    });
  }

  // hub -> extension: the hub staged a newer extension/ folder (its self-update); reload from disk like
  // the edge://extensions "Reload" button. The response goes out first, then the SW reloads after a
  // beat. The id (manifest key) and the stored pairing token are untouched; the SW reconnects with the
  // new version. No extra permission: chrome.runtime.reload().
  async reloadExtension() {
    const delay = 800;
    this.timers.setTimeout(() => {
      try { chrome.runtime.reload(); }
      catch (e) { this.log?.(`ext: runtime.reload failed: ${e && e.message || e}`); }
    }, delay);
    let version = '';
    try { version = chrome.runtime.getManifest().version; } catch { /* mock / test */ }
    return { ok: true, reloadInMs: delay, version };
  }

  async status() {
    await this.loadState();
    return {
      tabs: await this.tabsPayload(),
      attachedSites: this.debugger.attachedSites(),
      evalVia: { ...this.evalVia }, // last eval path per site (§4)
      // Sites whose claim tab the observer was last injected into (§5),
      // per this SW generation's injection records: between SW recycling
      // and the hub re-claiming it reads empty even though the previous
      // bridge/observer (content-script contexts outlive the SW) may
      // still be working. Diagnostics only, injection is best effort.
      observerSites: [...this.claims]
        .filter(([, tabId]) => this.observerTabs.has(tabId))
        .map(([site]) => site),
      observerGeneration: this.observerGeneration,
      pausedDebuggerTabs: await this.debuggerPausedTabs(),
      startupChecks: { ...this.startupChecks },
    };
  }

  // ---- stage 3 debugger primitives (protocol §4, debugger.js) ----

  async snapshot(params, context) {
    throwIfAbandoned(context, 'snapshot');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'snapshot');
    return this.debugger.snapshot(params.site, tab.id, params);
  }

  async click(params, context) {
    throwIfAbandoned(context, 'click');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'click');
    return this.debugger.click(params.site, tab.id, params);
  }

  async press(params, context) {
    throwIfAbandoned(context, 'press');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'press');
    return this.debugger.press(params.site, tab.id, params);
  }

  async fill(params, context) {
    throwIfAbandoned(context, 'fill');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'fill');
    return this.debugger.fill(params.site, tab.id, params);
  }

  async upload(params, context) {
    throwIfAbandoned(context, 'upload');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'upload');
    return this.debugger.upload(params.site, tab.id, params);
  }

  // Cross-machine upload (protocol §4): content arrives in chunks and is
  // assembled in the page; same claimed-tab routing as upload.
  async uploadBegin(params, context) {
    throwIfAbandoned(context, 'upload_begin');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'upload_begin');
    return this.debugger.uploadBegin(params.site, tab.id, params);
  }

  async uploadChunk(params, context) {
    throwIfAbandoned(context, 'upload_chunk');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'upload_chunk');
    return this.debugger.uploadChunk(params.site, tab.id, params);
  }

  async uploadCommit(params, context) {
    throwIfAbandoned(context, 'upload_commit');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'upload_commit');
    return this.debugger.uploadCommit(params.site, tab.id, params);
  }

  async uploadAbort(params, context) {
    throwIfAbandoned(context, 'upload_abort');
    const tab = await this.requireClaimedTab(params?.site, context);
    throwIfAbandoned(context, 'upload_abort');
    return this.debugger.uploadAbort(params.site, tab.id, params);
  }

  handlers() {
    const raw = {
      eval: (p, c) => this.eval(p, c),
      navigate: (p, c) => this.navigate(p, c),
      reload: (p, c) => this.reload(p, c),
      recover_runtime: (p, c) => this.recoverRuntime(p, c),
      snapshot: (p, c) => this.snapshot(p, c),
      click: (p, c) => this.click(p, c),
      press: (p, c) => this.press(p, c),
      fill: (p, c) => this.fill(p, c),
      upload: (p, c) => this.upload(p, c),
      upload_begin: (p, c) => this.uploadBegin(p, c),
      upload_chunk: (p, c) => this.uploadChunk(p, c),
      upload_commit: (p, c) => this.uploadCommit(p, c),
      upload_abort: (p, c) => this.uploadAbort(p, c),
      status: () => this.status(),
      reload_extension: () => this.reloadExtension(),
      open: (p) => this.open(p),
      close: (p) => this.close(p),
      close_tab: (p) => this.closeTab(p),
      claim: (p) => this.claim(p),
      release: (p) => this.release(p),
      prune: (p) => this.prune(p),
    };
    // Page methods for one site run one at a time (the hub serializes per
    // tab, but after a hub deadline it moves on while the old handler may
    // still be running here — without this queue, hung evals pile up on
    // the page). A request abandoned while queued never runs.
    const QUEUED = new Set(['eval', 'navigate', 'reload', 'recover_runtime', 'snapshot', 'click', 'press', 'fill',
      'upload', 'upload_begin', 'upload_chunk', 'upload_commit', 'upload_abort']);
    this.siteQueues = this.siteQueues || new Map();
    const wrapped = {};
    for (const [method, handler] of Object.entries(raw)) {
      wrapped[method] = async (params, context) => {
        const site = params?.site;
        const queuedAt = this.now();
        const run = async () => {
          if (context) {
            context.diag = context.diag || {};
            context.diag.queueWaitMs = Math.max(0, this.now() - queuedAt);
            context.diag.startedAt = this.now();
          }
          if (context?.abandoned) throw new ExtError('timeout', `${method} abandoned while queued`);
          // Idle detach counts *any* request for the tab, eval included (§6).
          const request = this.debugger.beginRequest(site);
          try {
            return await handler(params, context);
          } finally {
            this.debugger.endRequest(request);
          }
        };
        if (!QUEUED.has(method) || !site) return run();
        const prev = this.siteQueues.get(site) || Promise.resolve();
        const runBounded = async () => {
          const signal = context?.signal;
          if (!signal) return run();
          // Dispatch deadline passed: unblock the queue even if the
          // handler itself is still stuck in the page (snapshot/navigate
          // observed holding it 20-25 s). The handler's late result is
          // dropped by dispatch; the next request re-checks page state.
          return Promise.race([
            run(),
            new Promise((_, reject) => {
              if (signal.aborted) reject(new ExtError('timeout', `${method} abandoned by hub deadline`));
              else signal.addEventListener?.('abort', () =>
                reject(new ExtError('timeout', `${method} abandoned by hub deadline`)), { once: true });
            }),
          ]);
        };
        const next = prev.then(runBounded, runBounded);
        this.siteQueues.set(site, next.catch(() => {}));
        return next;
      };
    }
    return wrapped;
  }
}

// Scripting API failures are not page exceptions (protocol §9): a vanished
// tab is tab_gone; a removed frame / discarded / hung renderer is internal
// with a message the hub maps to tab_hung. Only in-page exceptions (and
// uncloneable results) stay eval_error.
export function classifyEvalFailure(e) {
  if (e instanceof ExtError) return e;
  const message = e?.message || String(e);
  if (/no tab with id/i.test(message)) return new ExtError('tab_gone', message);
  // Tab navigated off-site (new-tab/settings page) between the claim
  // check and executeScript: host permission no longer covers it.
  // tab_gone so the hub re-claims/opens instead of eval_error spam
  // (April 2026-12-25).
  if (/cannot access contents of the page|missing host permission|cannot access a chrome/i.test(message)) {
    return new ExtError('tab_gone', message);
  }
  if (/frame with id \d+ was removed|target closed|renderer|is busy|discard/i.test(message)) {
    const tagged = /target closed|renderer|is busy/i.test(message)
      ? message
      : `${message} (target closed)`;
    return new ExtError('internal', tagged);
  }
  return new ExtError('eval_error', message);
}

// undefined -> null; uncloneable (function/symbol/bigint/circular) ->
// eval_error (protocol §4). Chrome's scripting API already rejects most
// uncloneable results; this guards the values that do cross. The seen
// set is a path set (removed on the way out), not a visited set: a DAG
// that merely shares a sub-object ({a: shared, b: shared}) is perfectly
// cloneable and must not be misreported as circular.
export function serializeEvalResult(value) {
  if (value === undefined) return null;
  const path = new WeakSet();
  const walk = (v) => {
    if (v === undefined) return null;
    if (v === null || typeof v === 'string' || typeof v === 'boolean') return v;
    if (typeof v === 'number') return Number.isFinite(v) ? v : null;
    if (typeof v === 'bigint' || typeof v === 'function' || typeof v === 'symbol') {
      throw new ExtError('eval_error', 'eval result is not cloneable');
    }
    if (typeof v === 'object') {
      if (path.has(v)) throw new ExtError('eval_error', 'eval result is not cloneable (circular)');
      path.add(v);
      try {
        if (Array.isArray(v)) return v.map(walk);
        const out = {};
        for (const [k, val] of Object.entries(v)) out[k] = walk(val);
        return out;
      } finally {
        path.delete(v);
      }
    }
    return null;
  };
  return walk(value);
}
