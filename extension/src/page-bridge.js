// Page-event bridge, ISOLATED world (protocol §5, stage 4).
//
// The MAIN-world observer (page-observer.js) has no chrome.runtime, so it
// posts {__abPageEvent:1, kind} via window.postMessage and this script
// forwards it to the service worker, which re-checks that the sender tab
// is the current claim before emitting the hub `page` event. Injected by
// the SW into the claim tab only, before the observer, and re-injected on
// every document commit; the guard makes repeat injection a no-op.
//
// Trust note: any script running in the page can forge the postMessage.
// The blast radius is a spurious `page` hint for the claim tab (the hub
// re-reads page state; no content crosses), which the protocol's
// postMessage bridge design accepts. Origin/source/kind are still
// validated so unrelated frames and junk payloads are dropped here.
//
// SW offline/unreachable: the sendMessage rejection is swallowed and the
// event dropped — never queued (protocol §5; hub polling calibrates).
// If the extension context is invalidated (extension reload), the bridge
// stops itself; the SW re-injects a fresh bridge on the next claim/commit.
//
// Stop: SW sends {type:'ab-observer-stop'} (tabs.sendMessage) when the
// claim ends; the bridge forwards the stop to the MAIN observer and
// removes its listeners, clearing the guard for a possible re-claim.
//
// Classic script (no modules in injected files); tested under node:vm in
// extension/test/mock-hub.mjs.
(() => {
  const KEY = '__abPageBridge';
  if (window[KEY] && !window[KEY].stopped) return; // already installed
  const state = { stopped: false };
  window[KEY] = state;
  const KINDS = new Set(['transcript', 'activity', 'navigated']);

  const stop = () => {
    if (state.stopped) return;
    state.stopped = true;
    window.removeEventListener('message', onMessage);
    try { chrome.runtime.onMessage.removeListener(onRuntime); } catch { /* context gone */ }
    window.postMessage({ __abPageObserverStop: 1 }, location.origin);
  };

  const onMessage = (event) => {
    if (state.stopped) return;
    if (event.source !== window || event.origin !== location.origin) return;
    const data = event.data;
    if (!data || data.__abPageEvent !== 1 || !KINDS.has(data.kind)) return;
    try {
      const sent = chrome.runtime.sendMessage({ type: 'ab-page-event', kind: data.kind });
      // Dropped, not queued, when the SW/hub is unreachable (protocol §5).
      if (sent && typeof sent.catch === 'function') sent.catch(() => {});
    } catch {
      stop(); // extension context invalidated
    }
  };

  const onRuntime = (message) => {
    if (message && message.type === 'ab-observer-stop') stop();
  };

  window.addEventListener('message', onMessage);
  chrome.runtime.onMessage.addListener(onRuntime);
})();
