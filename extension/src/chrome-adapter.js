// Thin chrome.* adapter: the only module (besides background/options glue)
// that touches extension APIs, so tabs.js/connection.js stay node-testable.

import { ExtError } from './protocol.js';

let evalSeq = 0;

export function createChromeAdapter() {
  return {
    async listTabs() {
      return chrome.tabs.query({});
    },
    async getTab(id) {
      try {
        return await chrome.tabs.get(id);
      } catch {
        return null;
      }
    },
    async createTab({ url, active }) {
      return chrome.tabs.create({ url, active });
    },
    async updateTab(id, props) {
      return chrome.tabs.update(id, props);
    },
    async removeTab(id) {
      return chrome.tabs.remove(id);
    },
    async reloadTab(id) {
      return chrome.tabs.reload(id);
    },
    async restoreWindow(windowId) {
      if (windowId == null) return;
      try {
        await chrome.windows.update(windowId, { state: 'normal' });
      } catch {
        // Window may already be normal/gone; require_layout re-checks size.
      }
    },
    // MAIN-world eval (protocol §4). Which path to take is decided by a
    // harmless CSP probe (eval of a no-op) *before* the user expression
    // runs anywhere: pages whose CSP lacks 'unsafe-eval' (muse.ai)
    // throw EvalError on the probe, and only then do we fall back to
    // inserting a nonce'd inline <script> ('strict-dynamic' makes a
    // runtime-inserted script carrying the page nonce legal), with the
    // result handed back through window.__abR. Probing first means the
    // expression executes exactly once — the old try-direct-then-nonce
    // flow re-ran it whenever it threw an EvalError itself (nested eval,
    // CSP-shaped error) after already producing side effects. Still MAIN
    // world (the download hook must patch page prototypes) and never
    // debugger attach.
    // Returns { value, via: 'direct' | 'nonce' }; page exceptions throw
    // ExtError('eval_error') with .via set; scripting API failures throw the
    // raw error for tabs.js to classify (§9).
    async executeScript(tabId, expression) {
      const slotId = `e${++evalSeq}`;
      const results = await chrome.scripting.executeScript({
        target: { tabId },
        world: 'MAIN',
        // Self-contained: this function is serialized into the page.
        func: async (expr, slot) => {
          const norm = (v) => (v === undefined ? null : v);
          const errOf = (e) => ({
            name: (e && e.name) || 'Error',
            message: String((e && e.message) || e),
          });
          // CSP probe: decides direct vs nonce without executing expr.
          let cspBlocked = false;
          let probeError = null;
          try {
            (0, eval)('void 0');
          } catch (e) {
            probeError = errOf(e);
            cspBlocked = probeError.name === 'EvalError'
              || /Content Security Policy|unsafe-eval/i.test(probeError.message);
            if (!cspBlocked) return { ok: false, via: 'direct', error: probeError };
          }
          if (!cspBlocked) {
            try {
              return { ok: true, via: 'direct', value: norm(await (0, eval)(expr)) };
            } catch (e) {
              // Genuine page error (EvalError included): the expression
              // already ran; never re-run it through the nonce path.
              return { ok: false, via: 'direct', error: errOf(e) };
            }
          }
          // CSP-blocked: nonce inline-script path (expr runs here, once).
          {
            const info = probeError;
            const nonce = document.querySelector('script[nonce]')?.nonce;
            if (!nonce) {
              return {
                ok: false,
                via: 'nonce',
                error: {
                  name: 'EvalError',
                  message: `page CSP blocks eval and no script nonce found: ${info.message}`,
                },
              };
            }
            window.__abR = window.__abR || {};
            let resolve;
            const done = new Promise((r) => { resolve = r; });
            const entry = { started: false, resolve };
            window.__abR[slot] = entry;
            const script = document.createElement('script');
            script.nonce = nonce;
            // The expression must be an expression (protocol §4); existing
            // page scripts are IIFEs. Promise results are awaited here.
            script.textContent = `window.__abR[${JSON.stringify(slot)}].started = true;`
              + `(async () => { try { const v = await (${expr});`
              + `window.__abR[${JSON.stringify(slot)}].resolve({ ok: true, value: v === undefined ? null : v });`
              + `} catch (e) { window.__abR[${JSON.stringify(slot)}].resolve({ ok: false,`
              + `error: { name: (e && e.name) || 'Error', message: String((e && e.message) || e) } }); } })();`;
            (document.head || document.documentElement).appendChild(script);
            script.remove();
            if (!entry.started) {
              // Inline script runs synchronously up to its first await; not
              // started means CSP refused it despite the nonce.
              delete window.__abR[slot];
              return {
                ok: false,
                via: 'nonce',
                error: { name: 'EvalError', message: 'nonce script did not execute (page CSP)' },
              };
            }
            const result = await done;
            delete window.__abR[slot];
            return { ...result, via: 'nonce' };
          }
        },
        args: [expression, slotId],
      });
      const r = results?.[0];
      // InjectionResult.error: the injected function threw in-page and
      // executeScript still resolves — that is eval_error, not a null value.
      if (r?.error) {
        const err = new ExtError('eval_error', r.error.message || String(r.error));
        err.via = 'direct';
        throw err;
      }
      const envelope = r?.result;
      if (!envelope || typeof envelope !== 'object' || !('ok' in envelope)) {
        // Uncloneable results may degrade instead of rejecting; anything
        // that is not our envelope is treated as the raw value.
        return { value: envelope ?? null, via: 'direct' };
      }
      if (!envelope.ok) {
        const err = new ExtError('eval_error', envelope.error?.message || 'eval failed');
        err.via = envelope.via || 'direct';
        throw err;
      }
      return { value: envelope.value ?? null, via: envelope.via || 'direct' };
    },
    // Resolve with the committed URL on onCommitted/onHistoryStateUpdated
    // (frame 0), or null after the soft timeout (protocol §4 navigate).
    waitNavigation(tabId, timeoutMs) {
      return new Promise((resolve) => {
        let done = false;
        const finish = (url) => {
          if (done) return;
          done = true;
          clearTimeout(timer);
          chrome.webNavigation.onCommitted.removeListener(onCommitted);
          chrome.webNavigation.onHistoryStateUpdated.removeListener(onHistory);
          resolve(url);
        };
        const onCommitted = (details) => {
          if (details.tabId === tabId && details.frameId === 0) finish(details.url);
        };
        const onHistory = (details) => {
          if (details.tabId === tabId && details.frameId === 0) finish(details.url);
        };
        const timer = setTimeout(() => finish(null), timeoutMs);
        chrome.webNavigation.onCommitted.addListener(onCommitted);
        chrome.webNavigation.onHistoryStateUpdated.addListener(onHistory);
      });
    },
    // Fires on main-frame commit/history change; returns unsubscribe.
    // Used to abandon an eval whose page context navigation destroyed
    // (executeScript's promise may then never settle).
    onNavigate(tabId, cb) {
      const hit = (d) => { if (d.tabId === tabId && d.frameId === 0) cb(d.url); };
      chrome.webNavigation.onCommitted.addListener(hit);
      chrome.webNavigation.onHistoryStateUpdated.addListener(hit);
      return () => {
        chrome.webNavigation.onCommitted.removeListener(hit);
        chrome.webNavigation.onHistoryStateUpdated.removeListener(hit);
      };
    },
    // Page-event observer (protocol §5, stage 4): programmatic injection
    // into the claim tab only — no manifest content script, so non-claim
    // muse/hark tabs never run it. Bridge (ISOLATED) first so no observer
    // post is lost between the two injections. The SW generation token
    // is seeded into each world immediately before its file: same
    // generation re-injection is a no-op, a new generation replaces the
    // previous bridge/observer (extension-reload orphans included)
    // instead of being blocked by their guards. Both worlds are then
    // verified to actually hold this generation installed — a file that
    // silently no-opped rejects here rather than status false-reporting
    // the observer. Failures (tab still loading, discarded, navigated
    // off-site) reject for tabs.js to log; the next commit/re-claim
    // retries.
    async injectObserver(tabId, generation, { probe = false } = {}) {
      const seed = (world) => chrome.scripting.executeScript({
        target: { tabId },
        world,
        // Self-contained: this function is serialized into the page.
        func: (gen) => { window.__abPageGeneration = gen; },
        args: [generation],
      });
      const injectFile = (world, file) => chrome.scripting.executeScript({
        target: { tabId },
        world,
        files: [file],
      });
      await seed('ISOLATED');
      await injectFile('ISOLATED', 'src/page-bridge.js');
      await seed('MAIN');
      // API probe first (when enabled): hook fetch/WS before the
      // observer so the earliest page calls after commit are seen.
      if (probe) {
        await injectFile('MAIN', 'src/api-probe.js');
        // Locate probe: document_start registration is the real path;
        // late injection still catches send stacks on the live socket
        // only if it wraps before construct — on an already-loaded
        // page it mainly arms globals scan. Harmless if already on.
        try { await injectFile('MAIN', 'src/muse-locate.js'); } catch { /* hark tab: file still injects, hooks are generic */ }
      }
      await injectFile('MAIN', 'src/page-observer.js');
      for (const [world, key, genOverride] of [
        ['ISOLATED', '__abPageBridge'],
        ['MAIN', '__abPageObserver'],
        // Probe may be the document_start instance (no generation):
        // verify presence only, via the k/gen check below with gen null.
        ...(probe ? [['MAIN', '__abApiProbe', null]] : []),
      ]) {
        const results = await chrome.scripting.executeScript({
          target: { tabId },
          world,
          func: (k, gen) => {
            const s = window[k];
            return !!(s && !s.stopped && (gen === null || s.generation === gen));
          },
          args: [key, genOverride === undefined ? generation : genOverride],
        });
        if (results?.[0]?.result !== true) {
          throw new Error(`observer injection did not install (${world})`);
        }
      }
    },
    // Ask the bridge to stop itself and the MAIN observer (claim ended).
    // The generation tags which SW generation's observer this stop is
    // for: a stale stop (queued by a previous SW/claim cycle) must not
    // kill a newer generation's freshly injected observer. Rejects when
    // no bridge is listening (document already replaced); tabs.js treats
    // that as already-stopped.
    async stopObserver(tabId, generation) {
      await chrome.tabs.sendMessage(tabId, { type: 'ab-observer-stop', generation });
    },
    // Probe toggle off: stop only the MAIN probe, observer keeps running.
    async keepaliveTab(tabId) {
      await chrome.tabs.sendMessage(tabId, { type: 'ab-keepalive' });
    },
    async stopProbe(tabId, generation) {
      await chrome.tabs.sendMessage(tabId, { type: 'ab-probe-stop', generation });
    },
    // Probe document_start registration (muse locate + api probe):
    // hooking WebSocket construction must beat page scripts, which
    // programmatic injection after commit cannot. Registered only
    // while the probe toggle is on (default off); lines still only
    // reach the log from claim tabs (tabs.js onApiProbe).
    async setDocumentStartProbe(enabled) {
      const ids = ['ab-probe-bridge', 'ab-probe-api', 'ab-probe-locate'];
      try { await chrome.scripting.unregisterContentScripts({ ids }); } catch { /* none registered */ }
      if (!enabled) return;
      await chrome.scripting.registerContentScripts([
        { id: 'ab-probe-bridge', matches: ['https://muse.ai/*', 'https://hark.com/*'],
          js: ['src/page-bridge.js'], runAt: 'document_start', world: 'ISOLATED' },
        { id: 'ab-probe-api', matches: ['https://muse.ai/*', 'https://hark.com/*'],
          js: ['src/api-probe.js'], runAt: 'document_start', world: 'MAIN' },
        { id: 'ab-probe-locate', matches: ['https://muse.ai/*'],
          js: ['src/muse-locate.js'], runAt: 'document_start', world: 'MAIN' },
      ]);
    },
    // chrome.debugger (protocol §6): attach is on-demand only, driven by
    // debugger.js; the adapter just forwards. sendCommand resolves with
    // the CDP result object and rejects with the protocol error message.
    async debuggerAttach(tabId) {
      await chrome.debugger.attach({ tabId }, '1.3');
    },
    async debuggerDetach(tabId) {
      await chrome.debugger.detach({ tabId });
    },
    async debuggerSend(tabId, method, params) {
      return chrome.debugger.sendCommand({ tabId }, method, params);
    },
    async debuggerGetTargets() {
      return chrome.debugger.getTargets();
    },
    async sessionGet(key) {
      const out = await chrome.storage.session.get(key);
      return out?.[key];
    },
    async sessionSet(key, value) {
      await chrome.storage.session.set({ [key]: value });
    },
  };
}
