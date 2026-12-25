// Page-event observer, MAIN world (protocol §5, stage 4).
//
// Injected programmatically by the service worker into the claim tab only
// (chrome-adapter injectObserver) — deliberately NOT a manifest content
// script, so non-claim muse/hark tabs never run it. Re-injected on every
// document commit (webNavigation.onCommitted).
//
// Generation: the SW seeds window.__abPageGeneration (a fresh token per
// SW lifetime; page-readable, generation marker only, not a secret and
// never used for authentication) into this world before injecting,
// mirroring the ISOLATED bridge. Same generation re-injection is a
// no-op; a different generation replaces the previous observer (e.g.
// the one orphaned by an extension reload, whose guard used to block
// the new bridge/observer pair while status reported it installed).
// Replacement inherits the old fingerprint baseline and schedules a
// sample, so a change that landed during the swap still fires instead
// of being absorbed into a fresh baseline — page events do not gap.
// The adapter verifies this world's installed generation afterwards.
//
// Fingerprint gating + 200 ms coalescing are ported from the removed CDP
// driver's OBSERVER_JS (v0.3.65, eb30615): a MutationObserver schedules one
// fingerprint sample 200 ms after the first mutation of a burst (further
// mutations in the window coalesce into that sample; a fixed window rather
// than a resetting trailing timer so continuous token streaming cannot
// starve the event). Attributes are observed too (aria-label/disabled
// only, to bound mutation volume): a Send button relabelled Stop in
// place, or an ask button becoming enabled, mutates no child list and
// no text, and used to be missed entirely. An event is posted only when
// the fingerprint changed:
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
// Stop: the bridge forwards {__abPageObserverStop:1, generation} when the
// SW ends the claim; the observer disconnects and clears its guard so a
// later re-claim of the same tab can reinstall it (fresh baseline:
// changes while stopped do not fire). A stop tagged with a different
// generation (stale bridge from a previous SW cycle) is ignored. An
// observer installed without a generation accepts any stop, as before.
//
// Classic script (no modules in injected files); tested under node:vm in
// extension/test/mock-hub.mjs.
(() => {
  const KEY = '__abPageObserver';
  const generation = window.__abPageGeneration;
  const existing = window[KEY];
  if (existing && !existing.stopped && existing.generation === generation) {
    return; // same SW generation already installed
  }
  let inherited = null;
  if (existing && !existing.stopped) {
    // Replace the previous generation, inheriting its baseline (see
    // header). A pre-generation orphan has no stop(); its state object
    // still exposes obs/timer, and marking it stopped makes its
    // schedule/fire inert even if disconnect is unavailable.
    inherited = existing.cur || null;
    try { existing.stop?.(); } catch { /* orphan */ }
    existing.stopped = true;
    try { existing.obs?.disconnect?.(); } catch { /* orphan */ }
    if (existing.timer) clearTimeout(existing.timer);
    if (existing.keepalive) clearInterval(existing.keepalive);
  }
  const state = { stopped: false, generation, timer: 0, obs: null, cur: null, stop: null, keepalive: 0 };
  window[KEY] = state;

  // muse gateway keepalive (April: list only refreshed after manually
  // focusing the muse window — background/unfocused, the page releases
  // its gateway runtime, activeRuntime goes null, and hub calls fail
  // "gateway runtime not found" until focus wakes it). The claim tab
  // is already autoDiscardable=false; what remains is the page's own
  // idle release. Heartbeat: retain the runtime for this document
  // (once per runtime instance), prepare it when idle, and if it is
  // already released call the page's INIT hook to re-create it. All
  // guarded by typeof; on hark (no such globals) this is a no-op.
  // Page timers throttle in background tabs, so the SW alarm also
  // pokes the claim tab once a minute (tabs.keepaliveMuse).
  const keepaliveMuse = () => {
    if (state.stopped || window[KEY] !== state) return;
    tapGatewayEvents();
    try {
      const g = window.__hatchEarlyGatewayRuntimeState;
      // Cached runtime fallback: the page can clear the early-state
      // global entirely after long-hidden teardown (April 21:31,
      // pageAge 7 h); keepalive must still retain/prepare the last
      // known runtime instead of no-oping on g=null.
      const rt = (g && typeof g === 'object' && g.activeRuntime) || window.__abMuseRuntime || null;
      if (rt && typeof rt === 'object') {
        if (!rt.__abRetained) {
          rt.__abRetained = true;
          if (typeof rt.retainForDocument === 'function') rt.retainForDocument();
          else if (typeof rt.retain === 'function') window.__abMuseRelease = rt.retain();
        }
        let idle = false;
        try { idle = typeof rt.isIdle === 'function' && !!rt.isIdle(); } catch { /* ignore */ }
        if (idle && typeof rt.prepare === 'function') {
          const r = rt.prepare();
          if (r && typeof r.catch === 'function') r.catch(() => {});
        }
      } else if (g || window.__HATCH_GATEWAY_INIT__) {
        const init = window.__HATCH_GATEWAY_INIT__;
        if (typeof init === 'function') {
          const r = init();
          if (r && typeof r.catch === 'function') r.catch(() => {});
        }
        if (g && typeof g === 'object') {
          for (const m of ['start', 'prepare', 'retain']) {
            if (typeof g[m] === 'function') {
              const r = g[m]();
              if (r && typeof r.catch === 'function') r.catch(() => {});
            }
          }
        }
      }
    } catch { /* keepalive is best-effort, never break the page */ }
  };
  state.keepaliveMuse = keepaliveMuse;

  // Event-driven transcript updates (April 2026-12-25: muse new
  // messages not reaching hub chat promptly). The DOM fingerprint
  // misses messages in a session the page is not showing, and its
  // 200 ms setTimeout throttles to ~1/min in background tabs. The
  // gateway's own onEvent push has neither problem: tap it once per
  // snapshot and post the same page-event kinds, leading-edge
  // throttled by wall clock (no timers). Only the kind crosses.
  let lastEventPost = 0;
  let pendingKind = null;
  let pendingTimer = 0;
  const postKindNow = (kind) => {
    lastEventPost = Date.now();
    if (!state.stopped && window[KEY] === state) {
      window.postMessage({ __abPageEvent: 1, kind }, location.origin);
    }
  };
  const postKind = (kind) => {
    const now = Date.now();
    const wait = 250 - (now - lastEventPost);
    if (wait <= 0) { postKindNow(kind); return; }
    // Trailing edge is mandatory: the final delta of a reply often
    // lands inside the 250 ms window, and dropping it left the hub
    // transcript stale until an unrelated event/poll (April
    // 2026-12-25). Transcript outranks activity in the merge.
    if (!pendingKind || kind === 'transcript') pendingKind = kind;
    if (!pendingTimer) {
      pendingTimer = setTimeout(() => {
        pendingTimer = 0;
        const k = pendingKind;
        pendingKind = null;
        if (k) postKindNow(k);
      }, wait);
    }
  };
  state.postKind = postKind;
  const tapGatewayEvents = () => {
    try {
      const g = window.__hatchEarlyGatewayRuntimeState;
      const rt = (g && typeof g === 'object' && g.activeRuntime) || window.__abMuseRuntime || null;
      if (!rt || typeof rt.getSnapshot !== 'function') return;
      const snap = rt.getSnapshot();
      if (!snap || typeof snap.onEvent !== 'function') return;
      // Generation-aware tap marker (April 2026-12-25, reply in the
      // muse page but hub transcript stale for minutes): startup /
      // SW-recycle reinjection replaces this observer, whose old
      // callbacks are inert (window[KEY] moved on) — but a boolean
      // __abObserverTapped on the surviving snapshot made the NEW
      // observer skip subscribing, killing gateway events for the
      // life of the page. The marker therefore carries the observer
      // generation; a different generation re-subscribes. A replaced
      // runtime/snapshot has no marker and is tapped by keepalive.
      const tapKey = generation || 'observer';
      if (snap.__abObserverTapped === tapKey) return;
      snap.__abObserverTapped = tapKey;
      for (const name of ['delta.presentation', 'message.assistant', 'message.user', 'sessions.updated']) {
        try { snap.onEvent(name, () => postKind('transcript')); } catch { /* name may not exist */ }
      }
      for (const name of ['activity.updated', 'approvals.snapshot', 'agent.status']) {
        try { snap.onEvent(name, () => postKind('activity')); } catch { /* name may not exist */ }
      }
    } catch { /* tap is best-effort; DOM fingerprint remains */ }
  };
  state.tapGatewayEvents = tapGatewayEvents;

  const fingerprint = () => {
    // Message rows: muse rows carry data-message-id (data-message-item on
    // older builds); hark rows do too, with the bubble nested inside, so
    // bubble selectors are only a fallback when no row ids exist. Scope
    // to the transcript log first (as hub's muse signature does): sidebar
    // or preview cards carrying the same attribute would otherwise land
    // in items[last] and mask streaming growth when count is unchanged.
    let items = document.querySelectorAll(
      '[role="log"] [data-message-item], [role="log"] [data-message-id]');
    if (!items.length) {
      items = document.querySelectorAll('[data-message-item], [data-message-id]');
    }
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
    const stopBtn = [...document.querySelectorAll('button')].some((b) =>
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
    return { msg, act: [stopBtn, typing, read, ask].join('|'), path: location.pathname };
  };

  const fire = () => {
    state.timer = 0;
    if (state.stopped || window[KEY] !== state) return;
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
    if (pendingTimer) clearTimeout(pendingTimer);
    pendingTimer = 0;
    pendingKind = null;
    if (state.keepalive) clearInterval(state.keepalive);
    state.keepalive = 0;
    if (state.obs) state.obs.disconnect();
    window.removeEventListener('message', onMessage);
    window.removeEventListener('popstate', schedule);
  };
  state.stop = stop;

  const onMessage = (event) => {
    if (event.source !== window || event.origin !== location.origin) return;
    if (event.data && event.data.__abKeepalive === 1) { keepaliveMuse(); return; }
    if (!event.data || event.data.__abPageObserverStop !== 1) return;
    if (state.generation && event.data.generation !== state.generation) return;
    stop();
  };
  window.addEventListener('message', onMessage);
  // Back/forward SPA navigation may not mutate immediately; sample anyway.
  window.addEventListener('popstate', schedule);

  state.cur = inherited || fingerprint();
  state.obs = new MutationObserver(schedule);
  const start = () => {
    if (!state.stopped && document.documentElement) {
      state.obs.observe(document.documentElement, {
        childList: true,
        subtree: true,
        characterData: true,
        // In-place Send->Stop relabel / ask enable: no childList or
        // characterData mutation, attribute only.
        attributes: true,
        attributeFilter: ['aria-label', 'disabled'],
      });
    }
  };
  if (document.documentElement) start();
  else document.addEventListener('DOMContentLoaded', start, { once: true });
  // Inherited baseline: sample once so a delta accumulated across the
  // generation swap fires instead of being absorbed.
  if (inherited) schedule();
  // Retain/wake the muse gateway now and on a heartbeat (see
  // keepaliveMuse); background timer throttling is backstopped by
  // the SW alarm poke.
  keepaliveMuse();
  // No in-page interval: background timers throttle to ~1/min, so the
  // SW drives keepalive via bridge message every 10 s (background.js).
})();
