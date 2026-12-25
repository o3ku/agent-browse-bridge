// Page-event bridge, ISOLATED world (protocol §5, stage 4).
//
// The MAIN-world observer (page-observer.js) has no chrome.runtime, so it
// posts {__abPageEvent:1, kind} via window.postMessage and this script
// forwards it to the service worker, which re-checks that the sender tab
// is the current claim before emitting the hub `page` event. Injected by
// the SW into the claim tab only, before the observer, and re-injected on
// every document commit.
//
// Generation: the SW seeds window.__abPageGeneration (a fresh token per
// SW lifetime) into this world immediately before injecting this file.
// Repeat injection with the same generation is a no-op; a different
// generation replaces the previous bridge. That is what unblocks the
// extension-reload case: the old bridge is orphaned (its chrome.runtime
// context is invalidated) but its guard used to make every re-injection
// a silent no-op, so page events died while status still reported the
// observer installed. Replacement marks the old state stopped (the old
// closure reads the same state object, so even a pre-generation orphan
// with no stop() goes inert) and does NOT forward a stop to the MAIN
// observer — the observer keeps posting and the new bridge picks the
// posts up, so events do not gap across the swap. The adapter verifies
// this world's installed generation after injection, so a bridge that
// did not actually install fails the injection instead of status
// false-reporting it.
//
// Trust note: any script running in the page can forge the postMessage.
// The blast radius is a spurious `page` hint for the claim tab (the hub
// re-reads page state; no content crosses), which the protocol's
// postMessage bridge design accepts. Origin/source/kind are still
// validated so unrelated frames and junk payloads are dropped here, and
// the SW rate-limits/coalesces what reaches it (tabs.js onPageEvent).
//
// SW offline/unreachable: the sendMessage rejection is swallowed and the
// event dropped — never queued (protocol §5; hub polling calibrates).
// If the extension context is invalidated (extension reload), the bridge
// stops itself; the SW re-injects a fresh bridge on the next claim/commit.
//
// Stop: SW sends {type:'ab-observer-stop', generation} (tabs.sendMessage)
// when the claim ends; the bridge forwards the stop (with its generation)
// to the MAIN observer and removes its listeners, clearing the guard for
// a possible re-claim. A stop tagged with a different generation — queued
// by a previous SW/claim cycle and delivered after this bridge was
// injected — is ignored, so it cannot kill the current observer. A
// bridge installed without a generation (pre-generation orphan shape)
// accepts any stop, as before.
//
// Classic script (no modules in injected files); tested under node:vm in
// extension/test/mock-hub.mjs.
(() => {
  const KEY = '__abPageBridge';
  const generation = window.__abPageGeneration;
  const existing = window[KEY];
  if (existing && !existing.stopped && existing.generation === generation) {
    return; // same SW generation already installed
  }
  if (existing && !existing.stopped) {
    // Replace the previous generation (orphaned or not) without stopping
    // the MAIN observer: events keep flowing to the new bridge.
    try { existing.stop?.({ forwardStop: false }); } catch { /* orphan */ }
    existing.stopped = true;
  }
  const state = { stopped: false, generation, stop: null };
  window[KEY] = state;
  const KINDS = new Set(['transcript', 'activity', 'navigated']);

  const stop = (opts = {}) => {
    if (state.stopped) return;
    state.stopped = true;
    window.removeEventListener('message', onMessage);
    try { chrome.runtime.onMessage.removeListener(onRuntime); } catch { /* context gone */ }
    if (opts.forwardStop !== false) {
      window.postMessage(
        { __abApiProbeStop: 1, generation: state.generation },
        location.origin,
      );
      window.postMessage(
        { __abPageObserverStop: 1, generation: state.generation },
        location.origin,
      );
    }
  };
  state.stop = stop;

  const onMessage = (event) => {
    if (state.stopped || window[KEY] !== state) return;
    if (event.source !== window || event.origin !== location.origin) return;
    const data = event.data;
    // API probe lines (api-probe.js, diagnostic only): structure-only
    // text, length-capped here; the SW re-checks claim + toggle and
    // logbook redaction runs before storage.
    if (data && data.__abApiProbe === 1 && typeof data.line === 'string') {
      try {
        const sent = chrome.runtime.sendMessage(
          { type: 'ab-api-probe', line: data.line.slice(0, 600) });
        if (sent && typeof sent.catch === 'function') sent.catch(() => {});
      } catch {
        stop(); // extension context invalidated
      }
      return;
    }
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
    if (!message) return;
    // Probe toggle off: stop only the MAIN probe, bridge/observer stay.
    if (message.type === 'ab-probe-stop') {
      if (state.generation && message.generation !== state.generation) return;
      window.postMessage(
        { __abApiProbeStop: 1, generation: state.generation },
        location.origin,
      );
      return;
    }
    if (message.type === 'ab-keepalive') {
      window.postMessage({ __abKeepalive: 1 }, location.origin);
      return;
    }
    if (message.type !== 'ab-observer-stop') return;
    // Generation validation: only the SW generation that installed this
    // bridge may stop it (see header). Missing/mismatched tags are stale.
    if (state.generation && message.generation !== state.generation) return;
    stop();
  };

  window.addEventListener('message', onMessage);
  // Ask a document_start locate probe to replay its buffered lines:
  // it may have reported before this bridge was listening.
  try { window.postMessage({ __abLocateFlush: 1 }, location.origin); } catch { /* ignore */ }
  try {
    chrome.runtime.onMessage.addListener(onRuntime);
  } catch (e) {
    // Context already invalidated at injection time: do not leave a
    // guard behind that verification (or the next injection) would
    // mistake for an installed bridge.
    state.stopped = true;
    window.removeEventListener('message', onMessage);
    throw e;
  }
})();
