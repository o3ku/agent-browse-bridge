// Page-event observer, MAIN world (protocol §5, stage 4).
//
// Injected programmatically by the service worker into the claim tab only
// (chrome-adapter injectObserver) — deliberately NOT a manifest content
// script, so non-claim muse/hark tabs never run it. Re-injected on every
// document commit (webNavigation.onCommitted); the in-page guard makes a
// repeat injection into the same document a no-op.
//
// Fingerprint gating + 200 ms coalescing are ported from the removed CDP
// driver's OBSERVER_JS (v0.3.65, eb30615): a MutationObserver schedules one
// fingerprint sample 200 ms after the first mutation of a burst (further
// mutations in the window coalesce into that sample; a fixed window rather
// than a resetting trailing timer so continuous token streaming cannot
// starve the event). An event is posted only when the fingerprint changed:
//
//   msg  = message-row count | last row id | last row text length
//   act  = stop/cancel button | typing/narration chip | Read… status |
//          ask/window row with an enabled button
//   path = location.pathname
//
// kind: path changed -> "navigated" (SPA pushState; document navigation
// destroys this script and is reported by the SW as a `tab` event, which
// the hub turns into the same page_event — the SW dedupes the overlap),
// else msg changed -> "transcript", else act changed -> "activity".
// Only the kind crosses worlds, never page content (protocol §5):
// MAIN -> window.postMessage -> ISOLATED bridge (page-bridge.js) ->
// chrome.runtime.sendMessage -> SW -> hub `page` event frame.
//
// Stop: the bridge forwards {__abPageObserverStop:1} when the SW ends the
// claim; the observer disconnects and clears its guard so a later re-claim
// of the same tab can reinstall it. If the extension is reloaded the
// observer is orphaned but harmless: a fresh bridge injected on re-claim
// picks its posts up again, and the SW only forwards events from the
// current claim tab.
//
// Classic script (no modules in injected files); tested under node:vm in
// extension/test/mock-hub.mjs.
(() => {
  const KEY = '__abPageObserver';
  if (window[KEY] && !window[KEY].stopped) return; // already installed
  const state = { stopped: false, timer: 0, obs: null, cur: null };
  window[KEY] = state;

  const fingerprint = () => {
    // Message rows: muse rows carry data-message-id (data-message-item on
    // older builds); hark rows do too, with the bubble nested inside, so
    // bubble selectors are only a fallback when no row ids exist.
    let items = document.querySelectorAll('[data-message-item], [data-message-id]');
    if (!items.length) {
      items = document.querySelectorAll('[data-bubble-id], [data-testid="message-bubble"]');
    }
    const last = items[items.length - 1];
    const msg = items.length + '|'
      + (last
        ? (last.getAttribute('data-message-id')
          || last.getAttribute('data-bubble-id') || '')
          + '|' + (last.textContent || '').length
        : '');
    const stop = [...document.querySelectorAll('button')].some((b) =>
      /^(stop|cancel)/i.test((b.getAttribute('aria-label') || b.textContent || '').trim()));
    const typing = !!document.querySelector(
      '[data-testid="hatch-chat-typing-indicator"], [data-pel-impression^="status_"], '
      + '[data-testid="run-narration"], [data-testid="live-run-pill"]');
    const read = [...document.querySelectorAll('[data-testid="message-bubble"] [role="status"]')]
      .some((e) => /^(\.\.\.|…)?\s*read$/i.test((e.textContent || '').replace(/\s+/g, ' ').trim()));
    // An answered ask row stays in the transcript; only an ask/window row
    // that still offers an enabled button counts as awaiting (hark
    // activity.js uses the same rule).
    const ask = [...document.querySelectorAll('[data-entry-kind="ask"], [data-entry-kind="window"]')]
      .some((row) => [...row.querySelectorAll('button')]
        .some((b) => !b.disabled && (b.getAttribute('aria-label') || b.textContent || '').trim()));
    return { msg, act: [stop, typing, read, ask].join('|'), path: location.pathname };
  };

  const fire = () => {
    state.timer = 0;
    if (state.stopped) return;
    const next = fingerprint();
    const kind = next.path !== state.cur.path ? 'navigated'
      : next.msg !== state.cur.msg ? 'transcript'
        : next.act !== state.cur.act ? 'activity' : '';
    state.cur = next;
    if (kind) window.postMessage({ __abPageEvent: 1, kind }, location.origin);
  };

  const schedule = () => {
    if (!state.timer && !state.stopped) state.timer = setTimeout(fire, 200);
  };

  const stop = () => {
    if (state.stopped) return;
    state.stopped = true;
    if (state.timer) clearTimeout(state.timer);
    state.timer = 0;
    if (state.obs) state.obs.disconnect();
    window.removeEventListener('message', onMessage);
    window.removeEventListener('popstate', schedule);
  };

  const onMessage = (event) => {
    if (event.source === window && event.origin === location.origin
      && event.data && event.data.__abPageObserverStop === 1) stop();
  };
  window.addEventListener('message', onMessage);
  // Back/forward SPA navigation may not mutate immediately; sample anyway.
  window.addEventListener('popstate', schedule);

  state.cur = fingerprint();
  state.obs = new MutationObserver(schedule);
  const start = () => {
    if (!state.stopped && document.documentElement) {
      state.obs.observe(document.documentElement, {
        childList: true,
        subtree: true,
        characterData: true,
      });
    }
  };
  if (document.documentElement) start();
  else document.addEventListener('DOMContentLoaded', start, { once: true });
})();
