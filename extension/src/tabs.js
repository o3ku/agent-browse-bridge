// Tab claims, marks and the stage 1+2 primitives (protocol §3/§4/§5).
// All browser access goes through the injected adapter (chrome-adapter.js in
// the extension, a fake in extension/test/mock-hub.mjs).
//
// Adapter interface:
//   listTabs() -> [{id,url,title,active,lastAccessed,windowId}]
//   getTab(id) -> tab | null
//   createTab({url,active}) -> tab
//   updateTab(id, props) / removeTab(id) / reloadTab(id)
//   restoreWindow(windowId)
//   executeScript(tabId, expression) -> value (MAIN world, promise awaited)
//   waitNavigation(tabId, timeoutMs) -> committed url | null (soft timeout)
//   sessionGet(key) / sessionSet(key, value)   // chrome.storage.session

import { ExtError, requireSite, siteForUrl } from './protocol.js';

const TABS_THROTTLE_MS = 500;
const NAV_SOFT_TIMEOUT_MS = 5_000;

export class TabManager {
  constructor(adapter, opts = {}) {
    this.adapter = adapter;
    this.sendEvent = opts.sendEvent || (() => false);
    this.log = opts.log || (() => {});
    this.timers = opts.timers || { setTimeout, clearTimeout };
    this.claims = new Map(); // site -> tabId
    this.marks = {}; // abTabs mirror: { [tabId]: {site,url} }
    this.marksLoaded = false;
    this.lastTabsJson = null;
    this.tabsTimer = null;
    this.recentNav = new Map(); // tabId -> {url, at} dedupe onUpdated/onCommitted
  }

  async loadMarks() {
    if (this.marksLoaded) return;
    this.marksLoaded = true;
    try {
      this.marks = (await this.adapter.sessionGet('abTabs')) || {};
    } catch {
      this.marks = {};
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

  async requireClaimedTab(site) {
    requireSite(site);
    const tabId = this.claims.get(site);
    if (tabId == null) throw new ExtError('not_claimed', `no claim for site ${site}`);
    const tab = await this.adapter.getTab(tabId);
    if (!tab || siteForUrl(tab.url) !== site) {
      this.claims.delete(site);
      await this.unmark(tabId);
      throw new ExtError('tab_gone', `claimed tab for ${site} is gone`);
    }
    return tab;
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
    this.recentNav = new Map(); // tabId -> {url, at} dedupe onUpdated/onCommitted
      this.sendTabs().catch((e) => this.log(`tabs 上报失败：${e.message}`));
    }, TABS_THROTTLE_MS);
  }

  // Called by the adapter glue for tab lifecycle changes. Returns nothing;
  // claim-tab close/navigation also emits the `tab` event (§5).
  async onTabRemoved(tabId) {
    for (const [site, id] of this.claims) {
      if (id === tabId) {
        this.claims.delete(site);
        this.sendEvent('tab', { site, tabId, change: 'closed', url: '' });
      }
    }
    await this.unmark(tabId);
    this.scheduleTabs();
  }

  async onTabNavigated(tabId, url) {
    // tabs.onUpdated and webNavigation.onCommitted both report the same
    // document navigation; emit one `tab` event for it.
    const now = Date.now();
    const recent = this.recentNav.get(tabId);
    if (recent && recent.url === url && now - recent.at < 1000) {
      this.scheduleTabs();
      return;
    }
    this.recentNav.set(tabId, { url, at: now });
    for (const [site, id] of this.claims) {
      if (id === tabId) {
        this.sendEvent('tab', { site, tabId, change: 'navigated', url });
        if (siteForUrl(url) !== site) {
          // Navigated off-site: the claim no longer points at this site.
          this.claims.delete(site);
          await this.unmark(tabId);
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
    if (!Number.isInteger(tabId)) throw new ExtError('invalid_params', 'claim requires tabId');
    const tab = await this.adapter.getTab(tabId);
    if (!tab) throw new ExtError('tab_gone', `tab ${tabId} does not exist`);
    if (siteForUrl(tab.url) !== site) {
      throw new ExtError('invalid_params', `tab ${tabId} is not a ${site} page`);
    }
    const previous = this.claims.get(site);
    if (previous === tabId) {
      // Idempotent no-op (protocol §3): hub re-issues claim after every tabs
      // event; do not re-mark or flap autoDiscardable.
      return { site, tabId };
    }
    if (previous != null) await this.unmark(previous);
    this.claims.set(site, tabId);
    await this.mark(tabId, site, tab.url);
    await this.setAutoDiscardable(tabId, false);
    this.scheduleTabs();
    return { site, tabId };
  }

  async release({ site }) {
    requireSite(site);
    const tabId = this.claims.get(site);
    if (tabId != null) {
      this.claims.delete(site);
      await this.unmark(tabId);
      await this.setAutoDiscardable(tabId, true);
      this.scheduleTabs();
    }
    return {};
  }

  async open({ site, url, active, fresh, restoreWindow }) {
    requireSite(site);
    if (typeof url !== 'string' || siteForUrl(url) !== site) {
      throw new ExtError('invalid_params', `open url is not a ${site} page`);
    }
    const existingId = this.claims.get(site);
    if (existingId != null && !fresh) {
      const existing = await this.adapter.getTab(existingId);
      if (existing && siteForUrl(existing.url) === site) {
        if (restoreWindow) await this.adapter.restoreWindow(existing.windowId);
        return { tabId: existingId };
      }
      this.claims.delete(site);
      await this.unmark(existingId);
    }
    if (existingId != null && fresh) {
      this.claims.delete(site);
      await this.unmark(existingId);
      await this.adapter.removeTab(existingId).catch(() => {});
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
    await this.mark(tab.id, site, url);
    await this.setAutoDiscardable(tab.id, false);
    if (restoreWindow) await this.adapter.restoreWindow(tab.windowId);
    this.scheduleTabs();
    return { tabId: tab.id };
  }

  async close({ site }) {
    requireSite(site);
    const tabId = this.claims.get(site);
    if (tabId == null) return {};
    this.claims.delete(site);
    await this.unmark(tabId);
    await this.adapter.removeTab(tabId).catch(() => {});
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
    for (const [site, id] of this.claims) {
      if (id === tabId) this.claims.delete(site);
    }
    await this.unmark(tabId);
    await this.adapter.removeTab(tabId);
    this.scheduleTabs();
    return {};
  }

  async prune({ site }) {
    requireSite(site);
    await this.loadMarks();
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
    let value;
    try {
      value = await this.adapter.executeScript(tab.id, expression);
    } catch (e) {
      throw new ExtError('eval_error', e?.message || String(e));
    }
    return { value: serializeEvalResult(value) };
  }

  async navigate({ site, url }) {
    if (typeof url !== 'string' || siteForUrl(url) !== site) {
      throw new ExtError('invalid_params', `navigate url is not a ${site} page`);
    }
    const tab = await this.requireClaimedTab(site);
    const committed = this.adapter.waitNavigation(tab.id, NAV_SOFT_TIMEOUT_MS);
    await this.adapter.updateTab(tab.id, { url });
    const landed = await committed;
    const current = await this.adapter.getTab(tab.id);
    return { url: landed || current?.url || url };
  }

  async reload({ site }) {
    const tab = await this.requireClaimedTab(site);
    const committed = this.adapter.waitNavigation(tab.id, NAV_SOFT_TIMEOUT_MS);
    await this.adapter.reloadTab(tab.id);
    const landed = await committed;
    const current = await this.adapter.getTab(tab.id);
    return { url: landed || current?.url || tab.url };
  }

  async status() {
    return {
      tabs: await this.tabsPayload(),
      attachedSites: [], // debugger attach arrives in stage 3
    };
  }

  handlers() {
    return {
      eval: (p) => this.eval(p),
      navigate: (p) => this.navigate(p),
      reload: (p) => this.reload(p),
      status: () => this.status(),
      open: (p) => this.open(p),
      close: (p) => this.close(p),
      close_tab: (p) => this.closeTab(p),
      claim: (p) => this.claim(p),
      release: (p) => this.release(p),
      prune: (p) => this.prune(p),
    };
  }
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
