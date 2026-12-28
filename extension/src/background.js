// Service worker glue: config from storage.local, HubConnection + TabManager,
// chrome event wiring, alarms fallback wake (protocol §2/§5/§7).

import { HubConnection } from './connection.js';
import { TabManager } from './tabs.js';
import { createChromeAdapter } from './chrome-adapter.js';
import { DEFAULT_HUB_URL, EXT_VERSION, detectBrowserKind, pairingKeyOfHubUrl } from './protocol.js';
import { API_PROBE_KEY, LOG_STORAGE_KEY, LogBook } from './logbook.js';

// Diagnostic log panel (options page): always recording into a redacted
// 200-entry ring; the options toggle only shows/hides it, so opening the
// panel after a failure still shows the failure. Persisted in
// storage.session — survives SW recycling, gone when the browser closes
// (storage.local fallback for engines without session storage).
const logbook = new LogBook();
const logArea = chrome.storage.session || chrome.storage.local;
let logPersistDirty = false;
let logPersistChain = Promise.resolve();
function persistLog() {
  if (logPersistDirty) return; // the queued write snapshots at run time
  logPersistDirty = true;
  logPersistChain = logPersistChain.then(async () => {
    logPersistDirty = false;
    await logArea.set({ [LOG_STORAGE_KEY]: logbook.list() });
  }).catch(() => { /* diagnostics must never break the bridge */ });
}
// Entries recorded before the async restore lands are kept: restore()
// merges the persisted (older) entries underneath them.
const logReady = (async () => {
  try {
    const stored = await logArea.get([LOG_STORAGE_KEY]);
    logbook.restore(stored[LOG_STORAGE_KEY]);
  } catch { /* start empty */ }
  persistLog();
})();

function logEvent(level, category, msg) {
  const line = `[agent-bridge] [${category}] ${msg}`;
  if (level === 'info') console.log(line); else console.warn(line);
  logbook.add(level, category, msg);
  persistLog();
}
const log = (msg) => logEvent('warn', 'sw', msg);

// Manual pairing (protocol §2.1): an unpaired extension stays offline
// until the user fills the hub address in options and clicks 配对/连接
// (pairRequested). Paired extensions auto-reconnect. `paused` is the
// options page's explicit 断开.
async function getConfig() {
  const stored = await chrome.storage.local.get(['hubUrl', 'token', 'browserId', 'pairedHost', 'paused', 'pairRequested', 'pairRequestId']);
  // Migrate pre-scheme pairedHost (bare host:port): the stored
  // hubUrl is the address it was paired under (options clears the
  // pairing on any address change), so bind it to that scheme
  // instead of forcing every paired extension to re-pair on upgrade.
  const hubUrl = stored.hubUrl || DEFAULT_HUB_URL;
  const pairingKey = pairingKeyOfHubUrl(hubUrl);
  if (stored.pairedHost && pairingKey && !stored.pairedHost.includes('://')
      && pairingKey.endsWith(`://${stored.pairedHost}`)) {
    stored.pairedHost = pairingKey;
    await chrome.storage.local.set({ pairedHost: pairingKey });
  }
  return {
    hubUrl,
    token: stored.token || null,
    browserId: stored.browserId || null,
    pairedHost: stored.pairedHost || null,
    paused: !!stored.paused,
    pairRequested: !!stored.pairRequested,
    pairRequestId: stored.pairRequestId || null,
    browserKind: detectBrowserKind(navigator.userAgent, navigator.userAgentData?.brands),
  };
}

const tabs = new TabManager(createChromeAdapter(), {
  sendEvent: (event, params) => connection.sendEvent(event, params),
  log: (msg) => logEvent('warn', 'tabs', msg),
  logEvent,
  startupHealthCheck: true,
});

// Keep one muse + one hark tab open while paired (April 2026-12-25):
// a closed site tab reopens in the background and is claimed. Never
// while unpaired/paused — manual pairing stays manual.
async function ensureSiteTabs() {
  const stored = await chrome.storage.local.get(['token', 'paused']);
  if (!stored.token || stored.paused) return;
  await tabs.ensureSiteTabs();
}

const handlers = tabs.handlers();
const baseStatus = handlers.status;
handlers.status = async () => {
  const config = await getConfig();
  return {
    browserId: config?.browserId || '',
    extVersion: EXT_VERSION,
    ...(await baseStatus()),
  };
};

const connection = new HubConnection({
  getConfig,
  savePairing: async ({ token, browserId, hubUrl, pairedHost }) => {
    // pairedHost binds the token to this exact scheme://host:port (§10): a later
    // address change clears the pairing instead of hello-ing it elsewhere.
    await chrome.storage.local.remove(['pairRequestId']);
    await chrome.storage.local.set({
      token, browserId,
      ...(hubUrl ? { hubUrl } : {}),
      pairedHost: pairedHost || pairingKeyOfHubUrl(hubUrl),
    });
  },
  savePairRequestId: async (pairRequestId) => { await chrome.storage.local.set({ pairRequestId }); },
  saveBrowserId: async (browserId) => { await chrome.storage.local.set({ browserId }); },
  clearPairing: async () => {
    // Also drops pairRequested: revoke/invalid/address-change returns to
    // manual pairing, never an automatic pair_request.
    await chrome.storage.local.remove(['token', 'browserId', 'pairedHost', 'pairRequested']);
  },
  // Retry waits (pair rejection / slow retry / superseded) survive SW
  // recycling in storage.local, so the 1-minute alarm cannot punch
  // through a multi-minute wait after a cold start. These keys are not
  // in the storage.onChanged restart list below, so writing them does
  // not restart the connection they describe.
  loadRetryState: async () => {
    const stored = await chrome.storage.local.get(['retryNotBefore', 'retryState', 'retryDetail']);
    return stored.retryNotBefore
      ? { retryNotBefore: stored.retryNotBefore, state: stored.retryState, detail: stored.retryDetail }
      : null;
  },
  saveRetryState: async (state) => {
    if (!state) {
      await chrome.storage.local.remove(['retryNotBefore', 'retryState', 'retryDetail']);
    } else {
      await chrome.storage.local.set({
        retryNotBefore: state.retryNotBefore,
        retryState: state.state,
        retryDetail: state.detail,
      });
    }
  },
  onDisconnected: () => {
    tabs.abortAllUploads().catch((e) => log(e.message));
    // Permanent debugger keeps get a bounded grace: a hub restart reconnects within seconds and nothing
    // detaches; a hub that stays away does not leave the automation banner on forever.
    try { tabs.hubDisconnected(); } catch (e) { log(e.message); }
  },
  createSocket: (url) => new WebSocket(url),
  handlers,
  log: (msg) => logEvent('warn', 'connection', msg),
  logEvent,
  onConnected: (welcome) => {
    tabs.setPolicy(welcome?.policy);
    // hello succeeded: the first tabs event triggers hub claim allocation.
    tabs.sendTabs(true).catch((e) => log(`tabs 上报失败：${e.message}`));
    // A kept debugger session that survived the reconnect emits no new attach event: tell the hub once.
    try { tabs.debugger.reportAttached('handshake_state'); } catch (e) { log(`attach 上报失败：${e && e.message || e}`); }
    ensureSiteTabs().catch((e) => log(e.message));
    // Reconnect health check (once per SW lifetime per site; healthy
    // => no debugger attach). Claim usually beats this and wins.
    tabs.startupCheckAll('reconnect').catch((e) => log(e.message));
  },
});

// ---- tab lifecycle -> tabs/tab events (protocol §5) ----
// Only url/complete/created/removed/activated trigger a resend; onUpdated
// fires a dozen times per navigation otherwise.

chrome.tabs.onCreated.addListener(() => tabs.scheduleTabs());
chrome.tabs.onRemoved.addListener((tabId) => {
  tabs.onTabRemoved(tabId)
    .then(() => ensureSiteTabs())
    .catch((e) => log(e.message));
});
chrome.tabs.onActivated.addListener((info) => { tabs.onTabActivated(info.tabId).catch((e) => log(e.message)); });
chrome.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
  if (changeInfo.url || changeInfo.status === 'complete') {
    if (changeInfo.url) {
      tabs.onTabNavigated(tabId, changeInfo.url, { phase: 'updated' }).catch((e) => log(e.message));
    } else {
      tabs.scheduleTabs();
    }
  }
  void tab;
});

// Earliest navigation signal (P0-6): onBeforeNavigate fires with the
// target URL before the document is replaced, so the debugger session
// and claim are invalidated synchronously in that tick instead of after
// the async claim cleanup that onUpdated/onCommitted used to trigger.
// Subframe navigations never touch the claim tab's document.
chrome.webNavigation.onBeforeNavigate.addListener((details) => {
  if (details.frameId === 0) {
    tabs.onBeforeNavigate(details.tabId, details.url).catch((e) => log(e.message));
  }
});

// SPA navigations (pushState) do not fire tabs.onUpdated with a url; the
// claim tab's document-level navigation must still be reported (§5).
chrome.webNavigation.onHistoryStateUpdated.addListener((details) => {
  if (details.frameId === 0) {
    // Same-document navigation: report it, but refs stay valid.
    tabs.onTabNavigated(details.tabId, details.url, { sameDocument: true })
      .catch((e) => log(e.message));
  }
});
chrome.webNavigation.onCommitted.addListener((details) => {
  if (details.frameId === 0) {
    // Document replaced: report navigation + re-inject the page observer
    // into the claim tab (protocol §5, stage 4). This listener also wakes
    // the SW, so injection does not depend on the hub connection being up.
    tabs.onDocumentCommitted(details.tabId, details.url).catch((e) => log(e.message));
  }
});

// Debugger detach not initiated by us (DevTools takeover, user cancel on
// the infobar, tab closed) -> attach event with the mapped reason (§5/§6).
chrome.debugger.onDetach.addListener((source, reason) => {
  if (source.tabId != null) tabs.onDebuggerDetach(source.tabId, reason);
});

// ---- wake paths ----

chrome.alarms.create('agent-bridge-keepalive', { periodInMinutes: 1 });
// SW timers are not page-throttled; 10 s keepalive beats the muse
// page's idle release. 1-minute alarm above backstops SW recycling.
setInterval(() => { tabs.keepaliveMuse().catch(() => {}); }, 10000);
chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name === 'agent-bridge-keepalive') {
    connection.ensureConnected();
    // Sweep expired cross-machine upload assemblies out of pages (§4):
    // hub crash / SW restart must not leave up to 64 MiB sitting in a page.
    tabs.sweepUploads().catch((e) => log(e.message));
    // muse gateway keepalive: background page releases its runtime;
    // retain/INIT-poke the claim tab so hub calls work unfocused.
    tabs.keepaliveMuse().catch((e) => log(e.message));
    ensureSiteTabs().catch((e) => log(e.message));
  }
});

chrome.storage.onChanged.addListener((changes, area) => {
  if (area !== 'local') return;
  if (changes.hubUrl || changes.token || changes.browserId || changes.pairedHost || changes.paused || changes.pairRequested) {
    connection.restart().catch((e) => log(e.message));
  }
  if (changes[API_PROBE_KEY]) {
    tabs.setProbeEnabled(!!changes[API_PROBE_KEY].newValue)
      .catch((e) => log(e.message));
  }
});

// API probe toggle state at SW start (default off).
chrome.storage.local.get([API_PROBE_KEY]).then((stored) => {
  if (stored[API_PROBE_KEY]) return tabs.setProbeEnabled(true);
  return null;
}).catch(() => {});

// Page-event bridge (ISOLATED world, claim tab only) + options page.
// The sender tab id is authoritative; TabManager re-checks it against the
// current claims and drops the event when the hub is disconnected —
// never queued (protocol §5). No explicit ensureConnected here, but be
// honest about the limit: a bridge sendMessage wakes a recycled SW and
// the top-level connection.ensureConnected() at the bottom runs on every
// cold start, so page events do indirectly trigger reconnect attempts.
// What keeps that from defeating the unauthorized slow-retry cadence is
// the SW's ~30 s idle recycling bounding cold starts, plus the
// connection layer's own backoff; alarms/backoff own steady reconnect.
chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (message?.type === 'ab-page-event') {
    if (sender.tab?.id != null) {
      tabs.onPageEvent(sender.tab.id, message.kind).catch((e) => log(e.message));
    }
    return false;
  }
  if (message?.type === 'ab-api-probe') {
    if (sender.tab?.id != null) {
      tabs.onApiProbe(sender.tab.id, message.line).catch(() => {});
    }
    return false;
  }
  if (message?.type === 'getStatus') {
    tabs.debuggerPausedTabs()
      .then((pausedDebuggerTabs) => sendResponse({ ...connection.status(), pausedDebuggerTabs }))
      .catch(() => sendResponse(connection.status()));
    return true;
  }
  if (message?.type === 'getLog') {
    // Await the restore so a panel opened right after an SW recycle does
    // not flash an empty log that then fills in.
    logReady.then(() => sendResponse({ entries: logbook.list() }));
    return true;
  }
  if (message?.type === 'clearLog') {
    // Through the SW, not storage directly: the in-memory ring is the
    // source of truth and would re-persist a storage-only clear.
    logReady.then(async () => {
      logbook.clear();
      persistLog();
      await logPersistChain.catch(() => {});
      sendResponse({ entries: [] });
    });
    return true;
  }
  if (message?.type === 'resumeDebuggerTab') {
    // Only the extension options page is a user authorization surface; a tab
    // message or a Hub request must never clear this pause.
    if (sender.id !== chrome.runtime.id || sender.url !== chrome.runtime.getURL('options.html')) return false;
    tabs.resumeDebuggerTab(message.tabId)
      .then((result) => sendResponse(result))
      .catch((e) => sendResponse({ ok: false, code: e?.code || 'internal', message: e?.message || String(e) }));
    return true;
  }
  if (message?.type === 'reconnect') {
    connection.restart().then(() => sendResponse(connection.status()));
    return true;
  }
  return false;
});

// Toolbar icon opens the pairing/options page (no popup by design).
chrome.action.onClicked.addListener(() => chrome.runtime.openOptionsPage());

chrome.runtime.onInstalled.addListener((details) => {
  // install/update (incl. unpacked reload): force startup check so
  // unrefreshed pages get new-generation bridge/observer replaced +
  // verified and muse runtime confirmed, instead of orphans.
  tabs.noteInstalled(details?.reason === 'install' ? 'install' : 'update');
  tabs.reconcileDebugger().catch((e) => log(e.message));
  connection.ensureConnected();
  tabs.startupCheckAll('update').catch((e) => log(e.message));
});
chrome.runtime.onStartup.addListener(() => connection.ensureConnected());

// SW (re)start: a Chrome-side debugger attach may have survived SW
// recycling while our session table did not; detach leftovers on
// muse/hark pages so the first stage 3 call attaches cleanly.
logEvent('info', 'sw', `service worker 启动（扩展 ${EXT_VERSION}）`);
// Version-change without onInstalled (e.g. unpacked reload races):
// distinguish from ordinary SW restart, which only ping-checks.
chrome.storage.local.get(['lastExtVersion']).then(async (stored) => {
  if (stored.lastExtVersion && stored.lastExtVersion !== EXT_VERSION) {
    tabs.noteInstalled('version_change');
    await tabs.startupCheckAll('version_change');
  }
  await chrome.storage.local.set({ lastExtVersion: EXT_VERSION });
}).catch(() => {});
tabs.reconcileDebugger().catch((e) => log(e.message));
connection.ensureConnected();
