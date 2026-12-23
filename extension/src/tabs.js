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
//   injectObserver(tabId) / stopObserver(tabId) // page-event observer (§5)
//   sessionGet(key) / sessionSet(key, value)   // chrome.storage.session
//   debuggerAttach(tabId) / debuggerDetach(tabId)
//   debuggerSend(tabId, method, params) -> CDP result (debugger.js)

import { ExtError, SITES, requireSite, siteForUrl } from './protocol.js';
import { DebuggerSessions } from './debugger.js';

const TABS_THROTTLE_MS = 500;
const NAV_SOFT_TIMEOUT_MS = 5_000;
const PAGE_KINDS = new Set(['transcript', 'activity', 'navigated']);

export class TabManager {
  constructor(adapter, opts = {}) {
    this.adapter = adapter;
    this.sendEvent = opts.sendEvent || (() => false);
    this.log = opts.log || (() => {});
    this.timers = opts.timers || { setTimeout, clearTimeout };
    this.claims = new Map(); // site -> tabId (persisted as abClaims)
    this.marks = {}; // abTabs mirror: { [tabId]: {site,url} }
    this.stateLoading = null; // cached load promise (marks + claims)
    this.evalVia = {}; // site -> 'direct' | 'nonce' (last eval path, §4)
    this.lastTabsJson = null;
    this.tabsTimer = null;
    this.recentNav = new Map(); // tabId -> {url, at} dedupe onUpdated/onCommitted
    this.observerTabs = new Map(); // tabId -> url last injected (stage 4, §5)
    this.debugger = new DebuggerSessions(adapter, {
      sendEvent: this.sendEvent,
      log: this.log,
      timers: this.timers,
    });
  }

  // welcome.policy (protocol §2): debugger idle-detach interval (§6).
  setPolicy(policy) {
    this.debugger.setPolicy(policy);
  }

  // chrome.debugger.onDetach (background glue): DevTools takeover, user
  // cancel, tab closed (protocol §5 attach event reasons).
  onDebuggerDetach(tabId, reason) {
    this.debugger.onExternalDetach(tabId, reason);
  }

  // SW startup: detach muse/hark targets still attached from before the
  // SW was recycled (sessions are in-memory, Chrome attach is not).
  async reconcileDebugger() {
    await this.debugger.reconcile();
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
      })();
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

  // ---- page-event observer (protocol §5, stage 4) ----
  // Injected into the claim tab only. Best effort throughout: the observer
  // is a hint path, hub polling calibrates, so an injection failure (tab
  // still loading, discarded, off-site) is logged, never fails the claim,
  // and the next document commit retries. Non-forced calls skip a tab
  // already injected at the same URL (hub re-issues claim after every tabs
  // event); a document commit forces re-injection because the document —
  // and the observer with it — was replaced even when the URL is unchanged
  // (reload). After an SW restart the map is empty, so the re-claim
  // re-injects and the in-page guard dedupes.
  async ensureObserver(tabId, url, { force = false } = {}) {
    if (!force && url && this.observerTabs.get(tabId) === url) return true;
    try {
      await this.adapter.injectObserver(tabId);
    } catch (e) {
      this.log(`观察器注入失败 tab ${tabId}：${e.message}`);
      return false;
    }
    if (url) this.observerTabs.set(tabId, url);
    return true;
  }

  async stopObserver(tabId) {
    this.observerTabs.delete(tabId);
    try {
      await this.adapter.stopObserver(tabId);
    } catch {
      // No bridge listening: document already replaced or tab gone, which
      // means the observer is gone too.
    }
  }

  // Bridge -> SW page event (background glue passes the authoritative
  // sender tab id). Only the current claim tab may emit, site is the
  // family name of that claim (protocol §5); anything else — a tab whose
  // claim just ended, a forged kind — is dropped. When the hub connection
  // is down sendEvent returns false and the event is dropped, not queued.
  async onPageEvent(tabId, kind) {
    if (!PAGE_KINDS.has(kind)) return false;
    await this.loadState();
    for (const [site, id] of this.claims) {
      if (id !== tabId) continue;
      if (kind === 'navigated') {
        // The observer reports SPA pathname changes; the same navigation
        // already went out as a `tab` navigated event (onHistoryState-
        // Updated), which the hub turns into page_event("navigated").
        // Drop the duplicate; only a navigation webNavigation somehow
        // missed reaches the hub through here.
        const recent = this.recentNav.get(tabId);
        if (recent && Date.now() - recent.at < 1000) return false;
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
    await this.onTabNavigated(tabId, url);
    await this.loadState();
    for (const [site, id] of this.claims) {
      if (id === tabId && siteForUrl(url) === site) {
        await this.ensureObserver(tabId, url, { force: true });
      }
    }
  }

  async requireClaimedTab(site) {
    requireSite(site);
    await this.loadState();
    const tabId = this.claims.get(site);
    if (tabId == null) throw new ExtError('not_claimed', `no claim for site ${site}`);
    const tab = await this.adapter.getTab(tabId);
    if (!tab || siteForUrl(tab.url) !== site) {
      await this.dropClaim(site, tabId, { detachReason: tab ? 'release' : 'tab_gone' });
      throw new ExtError('tab_gone', `claimed tab for ${site} is gone`);
    }
    return tab;
  }

  // Single path for ending a claim (protocol §3/§5): clear the claim and
  // mark first (so the removeTab-triggered onTabRemoved cannot double-emit),
  // restore autoDiscardable when the page stays open, then emit `tab closed`
  // with the last marked URL. Used by close/close_tab/open-fresh, claim
  // switching, off-site navigation and vanished claim tabs alike.
  async dropClaim(site, tabId, { close = false, emitClosed = true, detachReason = 'release' } = {}) {
    // Ending a claim ends its debugger session too (refs die with it, §6),
    // and stops the page observer unless the tab itself is closing (§5).
    await this.debugger.detachSite(site, detachReason);
    if (!close) await this.stopObserver(tabId);
    else this.observerTabs.delete(tabId);
    await this.loadState();
    const lastUrl = this.marks[String(tabId)]?.url || '';
    if (this.claims.get(site) === tabId) {
      this.claims.delete(site);
      await this.saveClaims();
    }
    await this.unmark(tabId);
    if (close) {
      await this.adapter.removeTab(tabId).catch(() => {});
    } else {
      await this.setAutoDiscardable(tabId, true);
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
        active: !!t.active,
        lastAccessed: t.lastAccessed || 0,
        marked: Object.prototype.hasOwnProperty.call(this.marks, String(t.id)),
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
    this.observerTabs.delete(tabId);
    await this.loadState();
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

  async onTabNavigated(tabId, url, { sameDocument = false } = {}) {
    // tabs.onUpdated and webNavigation.onCommitted both report the same
    // document navigation; emit one `tab` event for it.
    const now = Date.now();
    const recent = this.recentNav.get(tabId);
    if (recent && recent.url === url && now - recent.at < 1000) {
      this.scheduleTabs();
      return;
    }
    this.recentNav.set(tabId, { url, at: now });
    // Refs die on document navigation (§6); same-document (pushState)
    // navigation keeps backendDOMNodeIds valid, and muse/hark switch
    // threads that way constantly — invalidating there would stale_ref
    // legitimate snap->click flows.
    if (!sameDocument) this.debugger.invalidateRefs(tabId);
    await this.loadState();
    for (const [site, id] of [...this.claims]) {
      if (id === tabId) {
        this.sendEvent('tab', { site, tabId, change: 'navigated', url });
        if (siteForUrl(url) !== site) {
          // Navigated off-site: the claim no longer points at this site.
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
    const previous = this.claims.get(site);
    if (previous === tabId) {
      // Idempotent no-op (protocol §3): hub re-issues claim after every tabs
      // event; do not re-mark or flap autoDiscardable. Still ensure the
      // observer: after an SW restart this re-claim is what restores it
      // (skipped when already injected at this URL).
      await this.ensureObserver(tabId, tab.url);
      return { site, tabId };
    }
    if (previous != null) await this.dropClaim(site, previous);
    this.claims.set(site, tabId);
    await this.saveClaims();
    await this.mark(tabId, site, tab.url);
    await this.setAutoDiscardable(tabId, false);
    await this.ensureObserver(tabId, tab.url);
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
        await this.ensureObserver(existingId, existing.url);
        if (restoreWindow) await this.adapter.restoreWindow(existing.windowId);
        return { tabId: existingId };
      }
      await this.dropClaim(site, existingId);
    }
    if (existingId != null && fresh) {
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
    // Best effort: a fresh tab may not have committed yet, in which case
    // onDocumentCommitted injects once the document lands.
    await this.ensureObserver(tab.id, url);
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
    } catch {
      // Best effort: some browsers reject it for pinned/visible tabs.
    }
  }

  // ---- eval / navigate / reload / status (protocol §4) ----

  async eval({ site, expression }) {
    if (typeof expression !== 'string' || !expression) {
      throw new ExtError('invalid_params', 'eval requires expression');
    }
    const tab = await this.requireClaimedTab(site);
    let outcome;
    try {
      outcome = await this.adapter.executeScript(tab.id, expression);
    } catch (e) {
      if (e?.via) this.evalVia[site] = e.via;
      throw classifyEvalFailure(e);
    }
    if (outcome?.via) this.evalVia[site] = outcome.via;
    return { value: serializeEvalResult(outcome?.value) };
  }

  async navigate({ site, url }) {
    if (typeof url !== 'string' || siteForUrl(url) !== site) {
      throw new ExtError('invalid_params', `navigate url is not a ${site} page`);
    }
    const tab = await this.requireClaimedTab(site);
    this.debugger.invalidateRefs(tab.id);
    const committed = this.adapter.waitNavigation(tab.id, NAV_SOFT_TIMEOUT_MS);
    await this.adapter.updateTab(tab.id, { url });
    const landed = await committed;
    const current = await this.adapter.getTab(tab.id);
    return { url: landed || current?.url || url };
  }

  async reload({ site }) {
    const tab = await this.requireClaimedTab(site);
    this.debugger.invalidateRefs(tab.id);
    const committed = this.adapter.waitNavigation(tab.id, NAV_SOFT_TIMEOUT_MS);
    await this.adapter.reloadTab(tab.id);
    const landed = await committed;
    const current = await this.adapter.getTab(tab.id);
    return { url: landed || current?.url || tab.url };
  }

  async status() {
    await this.loadState();
    return {
      tabs: await this.tabsPayload(),
      attachedSites: this.debugger.attachedSites(),
      evalVia: { ...this.evalVia }, // last eval path per site (§4)
      // Sites whose claim tab the observer was last injected into (§5);
      // diagnostics only, injection is best effort.
      observerSites: [...this.claims]
        .filter(([, tabId]) => this.observerTabs.has(tabId))
        .map(([site]) => site),
    };
  }

  // ---- stage 3 debugger primitives (protocol §4, debugger.js) ----

  async snapshot(params) {
    const tab = await this.requireClaimedTab(params?.site);
    return this.debugger.snapshot(params.site, tab.id, params);
  }

  async click(params) {
    const tab = await this.requireClaimedTab(params?.site);
    return this.debugger.click(params.site, tab.id, params);
  }

  async press(params) {
    const tab = await this.requireClaimedTab(params?.site);
    return this.debugger.press(params.site, tab.id, params);
  }

  async fill(params) {
    const tab = await this.requireClaimedTab(params?.site);
    return this.debugger.fill(params.site, tab.id, params);
  }

  async upload(params) {
    const tab = await this.requireClaimedTab(params?.site);
    return this.debugger.upload(params.site, tab.id, params);
  }

  handlers() {
    const raw = {
      eval: (p) => this.eval(p),
      navigate: (p) => this.navigate(p),
      reload: (p) => this.reload(p),
      snapshot: (p) => this.snapshot(p),
      click: (p) => this.click(p),
      press: (p) => this.press(p),
      fill: (p) => this.fill(p),
      upload: (p) => this.upload(p),
      status: () => this.status(),
      open: (p) => this.open(p),
      close: (p) => this.close(p),
      close_tab: (p) => this.closeTab(p),
      claim: (p) => this.claim(p),
      release: (p) => this.release(p),
      prune: (p) => this.prune(p),
    };
    // Idle detach counts *any* request for the tab, eval included (§6):
    // every site-scoped handler resets that site's idle timer and holds
    // the attach while it runs.
    const wrapped = {};
    for (const [method, handler] of Object.entries(raw)) {
      wrapped[method] = async (params) => {
        const site = params?.site;
        this.debugger.beginRequest(site);
        try {
          return await handler(params);
        } finally {
          this.debugger.endRequest(site);
        }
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
// uncloneable results; this guards the values that do cross.
export function serializeEvalResult(value) {
  if (value === undefined) return null;
  const seen = new WeakSet();
  const walk = (v) => {
    if (v === undefined) return null;
    if (v === null || typeof v === 'string' || typeof v === 'boolean') return v;
    if (typeof v === 'number') return Number.isFinite(v) ? v : null;
    if (typeof v === 'bigint' || typeof v === 'function' || typeof v === 'symbol') {
      throw new ExtError('eval_error', 'eval result is not cloneable');
    }
    if (typeof v === 'object') {
      if (seen.has(v)) throw new ExtError('eval_error', 'eval result is not cloneable (circular)');
      seen.add(v);
      if (Array.isArray(v)) return v.map(walk);
      const out = {};
      for (const [k, val] of Object.entries(v)) out[k] = walk(val);
      return out;
    }
    return null;
  };
  return walk(value);
}
