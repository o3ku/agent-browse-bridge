// Stage 3 debugger primitives (protocol §4/§4.1/§6/§9): on-demand
// chrome.debugger attach with idle detach, AX snapshot outline + refs, and
// trusted click/press/fill/upload over CDP. All browser access goes through
// the injected adapter (chrome-adapter.js in the extension, a fake in
// extension/test/mock-hub.mjs):
//
//   debuggerAttach(tabId) / debuggerDetach(tabId)
//   debuggerSend(tabId, method, params) -> CDP result object
//
// The outline format and click-point logic are ported from the removed CDP
// driver's ax_outline()/click_backend() (rs/hub/src/cdp.rs before v0.3.65),
// so the hub adapters' ref_of regexes keep working unchanged.
//
// Navigation race (P0-6): a claim check only proves the tab was on-site at
// that instant; the tab can navigate off-site between a probe and the
// irreversible CDP action that follows it (mousePressed / insertText /
// setFileInputFiles), and the attach would happily act on the foreign
// page. Defence in depth, all keyed by tabId + navigation generation:
//   1. noteNavigation() runs synchronously in the navigation event
//      handler (onBeforeNavigate / tabs.onUpdated url / onCommitted):
//      every document navigation bumps the tab's generation and clears
//      refs; an off-site navigation additionally marks the session dead,
//      rejects its pending CDP sends and starts the detach in the same
//      tick — no awaited claim cleanup is on the critical path.
//   2. Each primitive captures the generation when it starts and
//      re-validates (session still current + generation unchanged + tab
//      URL still the target site, via assertNavCurrent) immediately
//      before its irreversible action and before snapshot returns.
// In-site document navigation keeps the attach (protocol §6, recovery
// reload and keepAttached depend on it) and rebinds the session to the
// new generation; only the in-flight operation aborts. Same-document
// (pushState) navigation bumps nothing: it cannot leave the origin and
// backendDOMNodeIds stay valid.

import { DEBUGGER_PAUSED_CODE, ExtError, siteForUrl } from './protocol.js';

export const DEFAULT_IDLE_DETACH_MS = 8_000; // protocol §6: 5-10 s, hub policy overrides
export const RUNTIME_RECOVERY_REASON = 'runtime_never_created_after_reload';
export const EVAL_TIMEOUT_RECOVERY_REASON = 'eval_timeout_streak';
export const STARTUP_RECOVERY_REASON = 'startup_health_check';
// hub 0.3.162 / ext 0.4.42: the hub process restarted (or the extension reloaded) and owns no attachments;
// it asks for the kept attachment back right away. One request per reconnection (the hub dedupes for 15 s),
// so it gets a short cooldown instead of the 60 s that guards against attach storms on a frozen tab.
export const EXT_RECONNECT_REASON = 'ext_reconnect';
export const EXT_RECONNECT_COOLDOWN_MS = 10_000;
export const RUNTIME_RECOVERY_REASONS = new Set([RUNTIME_RECOVERY_REASON, EVAL_TIMEOUT_RECOVERY_REASON, STARTUP_RECOVERY_REASON, EXT_RECONNECT_REASON]);
export const RUNTIME_RECOVERY_COOLDOWN_MS = 60_000;
export const recoveryCooldownMs = (reason) => reason === EXT_RECONNECT_REASON ? EXT_RECONNECT_COOLDOWN_MS : RUNTIME_RECOVERY_COOLDOWN_MS;
// keepAttachedMs (recover_runtime, hub muse adapter): 0 = detach when idle; a window in ms = stay attached
// with focus emulation on at most that long (cap KEEP_WINDOW_MAX_MS); >= KEEP_PERMANENT_MS = permanent
// (ext 0.4.46, 2026-12-28): the session stays until the claim ends, the tab goes, the user cancels the
// automation banner or DevTools takes over, or the hub has been gone for KEEP_HUB_GONE_MS. The user chose
// the permanent banner over the layout jitter of an attach/detach cycle every keep window.
export const KEEP_PERMANENT_MS = 2_147_483_647; // INT32_MAX: survives the JSON/hub round trip, far above any window
export const KEEP_WINDOW_MAX_MS = 30 * 60_000;
export const KEEP_HUB_GONE_MS = 2 * 60_000;
export const keepIsPermanent = (keepAttachedMs) => Math.max(0, Number(keepAttachedMs) || 0) >= KEEP_PERMANENT_MS;
const ATTACH_TIMEOUT_MS = 4_000; // bounded attach (idea: anomalyco/browse, MIT)

const REF_RE = /^(e\d+|a\d+|f[0-9a-f]+)$/;

// chrome.debugger.onDetach reasons -> protocol §5 attach-event reasons.
const EXTERNAL_DETACH_REASONS = {
  replaced_with_devtools: 'devtools',
  canceled_by_user: 'canceled_by_user',
  target_closed: 'tab_gone',
};

export class DebuggerSessions {
  constructor(adapter, opts = {}) {
    this.adapter = adapter;
    this.sendEvent = opts.sendEvent || (() => false);
    this.log = opts.log || (() => {});
    // Diagnostic log panel (src/logbook.js): attach/detach only, and only
    // when wired — the hub already gets the attach event, and idle-detach
    // cycles would spam a plain console. The logbook merges the repeated
    // attach/detach pair into counted entries.
    this.logEvent = opts.logEvent || null;
    this.timers = opts.timers || { setTimeout: (...a) => globalThis.setTimeout(...a), clearTimeout: (id) => globalThis.clearTimeout(id) };
    this.now = opts.now || Date.now;
    this.isTabPaused = opts.isTabPaused || (() => false);
    this.onUserCancel = opts.onUserCancel || (() => {});
    this.idleDetachMs = DEFAULT_IDLE_DETACH_MS;
    this.runtimeRecoveries = new Map(); // site -> {promise, startedAt}
    this.sessions = new Map(); // site -> session (attached or attaching)
    // tabId -> {gen, url, at}: document-navigation generation (P0-6, see
    // noteNavigation). Entries are pruned when the tab is removed.
    this.navGenerations = new Map();
    this.detaching = new Map(); // tabId -> Set of in-flight self-initiated detaches
    this.attachingTabs = new Map(); // tabId -> Set of in-flight attach promises
    // tabId -> queue of expected onDetach echoes from our own detach
    // calls. Counted, not boolean: each self-detach expects exactly one
    // echo, an echo may arrive after a re-attach, and a genuine external
    // detach after the expected echoes are consumed must still register.
    this.expectedDetachEchoes = new Map();
    this.detachChecks = new Map(); // tabId -> session being verified after an ambiguous echo
    this.reconcilePromise = null; // reconcile() mutual exclusion
    this.activeRequests = new Set(); // inFlight handles (see beginRequest)
    this.uploads = new Map(); // uploadId -> cross-machine upload state (§4)
    this.uploadSeq = 0;
    // Per-SW-lifetime upload generation: uploadIds must not repeat after
    // an SW recycle, or a hub holding a pre-recycle id could chunk/commit
    // into a fresh assembly that reused the same sequential id.
    this.uploadGeneration = opts.uploadGeneration
      || globalThis.crypto?.randomUUID?.().replace(/-/g, '').slice(0, 12)
      || `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 10)}`;
  }

  isPaused(tabId) {
    return this.detachChecks.has(tabId) || !!this.isTabPaused(tabId);
  }

  assertNotPaused(tabId) {
    if (this.isPaused(tabId)) {
      throw new ExtError(DEBUGGER_PAUSED_CODE,
        `debugger paused for tab ${tabId}; resume it in the extension options`);
    }
  }

  // welcome.policy (protocol §2/§6). Out-of-range values are clamped to a
  // sane band rather than trusted blindly; the spec range is 5-10 s.
  setPolicy(policy) {
    const ms = policy?.debuggerIdleDetachMs;
    if (Number.isFinite(ms) && ms > 0) {
      this.idleDetachMs = Math.min(60_000, Math.max(1_000, Math.round(ms)));
      for (const session of this.sessions.values()) this.armIdle(session);
    }
  }

  attachedSites() {
    return [...this.sessions.values()].filter((s) => s.attached).map((s) => s.site);
  }

  // Idle = no request at all for that tab (eval included, protocol §6).
  // TabManager wraps every handler with begin/end; the stage 3 methods
  // below also count themselves so direct callers cannot idle-detach
  // mid-operation. Nested counts are fine.
  //
  // A handle binds to one session *instance*: begin may run before any
  // session exists (the request itself creates it in ensureAttached,
  // which then binds pending handles), and end must decrement that same
  // instance — looking the session up by site at end time would let a
  // request that outlived its session decrement (and idle-arm) its
  // replacement while the replacement's own request is still running.
  beginRequest(site) {
    const handle = { site: site || null, session: null, counted: false };
    if (!site) return handle;
    this.activeRequests.add(handle);
    const session = this.sessions.get(site);
    if (session && !session.closing && !session.dead) this.bindRequest(handle, session);
    return handle;
  }

  bindRequest(handle, session) {
    if (handle.session || handle.site !== session.site) return;
    handle.session = session;
    handle.counted = true;
    session.inFlight += 1;
    this.clearIdle(session);
  }

  bindPendingRequests(session) {
    for (const handle of this.activeRequests) this.bindRequest(handle, session);
  }

  endRequest(handle) {
    // Tolerate the old site-string form for direct callers: it can only
    // decrement the current session, which is exactly the race handles
    // exist to avoid, so internal callers always pass the handle.
    if (!handle || typeof handle !== 'object') {
      const session = handle ? this.sessions.get(handle) : null;
      if (!session) return;
      session.inFlight = Math.max(0, session.inFlight - 1);
      if (session.inFlight === 0) this.armIdle(session);
      return;
    }
    this.activeRequests.delete(handle);
    if (!handle.counted || !handle.session) return;
    handle.counted = false;
    const session = handle.session;
    session.inFlight = Math.max(0, session.inFlight - 1);
    if (session.inFlight === 0) this.armIdle(session);
  }

  clearIdle(session) {
    if (session.idleTimer != null) {
      this.timers.clearTimeout(session.idleTimer);
      session.idleTimer = null;
    }
  }

  armIdle(session) {
    this.clearIdle(session);
    if (!session.attached || session.inFlight > 0) return;
    if (session.keepAttachedUntil === Infinity) return; // permanent keep (KEEP_PERMANENT_MS): nothing expires it here
    const now = this.now();
    const keep = session.keepAttachedUntil > now ? session.keepAttachedUntil - now : 0;
    session.idleTimer = this.timers.setTimeout(() => {
      session.idleTimer = null;
      if (session.inFlight > 0) return; // a request bound after arming
      this.detachSession(session, keep ? 'keep_attached_expired' : 'idle_detach').catch((e) => this.log(`debugger detach 失败：${e.message}`));
    }, Math.max(this.idleDetachMs, keep));
  }

  /// After a hub reconnect (hub restart, extension reload): the hub's `attached` list is rebuilt from
  /// attach events only, so a kept session that survived the restart (no new attach event) looked
  /// detached. Replay the current state once per connection (0.4.45). A session whose permanent keep was
  /// put on the hub-gone grace timer gets the permanent keep back: the hub is here, so the grace is moot
  /// even if its reconnect recovery is skipped (tab_active) or on cooldown (0.4.46).
  reportAttached(reason = 'handshake_state') {
    for (const session of this.sessions.values()) {
      if (session.attached && !session.closing && !session.dead) {
        if (session.keepPermanent && session.keepAttachedUntil !== Infinity) {
          session.keepAttachedUntil = Infinity;
          this.armIdle(session);
        }
        this.sendEvent('attach', { site: session.site, attached: true, reason, tabId: session.tabId });
      }
    }
  }

  /// Hub connection dropped: a permanent keep must not outlive a hub that is not coming back. The grace
  /// is far longer than a hub restart (~3 s to reconnect); a hub that returns restores the keep in
  /// reportAttached, one that does not sees the session detach as keep_attached_expired.
  hubDisconnected() {
    for (const session of this.sessions.values()) {
      if (session.attached && !session.closing && !session.dead && session.keepPermanent && session.keepAttachedUntil === Infinity) {
        session.keepAttachedUntil = this.now() + KEEP_HUB_GONE_MS;
        this.armIdle(session);
      }
    }
  }

  /// Detach the current session of a site if attached (claim ended, tab gone, navigation off-site).
  /// The user focusing the claimed tab no longer detaches (0.4.46): the session is meant to stay.
  async detachSite(site, reason) {
    const session = this.sessions.get(site);
    if (session?.attached) await this.detachSession(session, reason);
  }

  // The tab must still belong to the site at attach time, not just when
  // TabManager checked the claim: it may have navigated off-site (or
  // closed) between that check and the attach IPC, or during it.
  // Attaching a debugger to a non-site page is never acceptable.
  async requireSiteTab(site, tabId) {
    if (typeof this.adapter.getTab !== 'function') return;
    const tab = await this.adapter.getTab(tabId).catch(() => null);
    if (!tab || siteForUrl(tab.url) !== site) {
      throw new ExtError('tab_gone', `claimed tab for ${site} is gone`);
    }
  }

  registerTabWork(map, tabId, work) {
    let set = map.get(tabId);
    if (!set) {
      set = new Set();
      map.set(tabId, set);
    }
    set.add(work);
    const done = () => {
      set.delete(work);
      if (set.size === 0 && map.get(tabId) === set) map.delete(tabId);
    };
    work.then(done, done);
  }

  // One expected onDetach echo per self-initiated detach call. The
  // expectation survives the detach promise resolving (Chrome may
  // deliver the echo after a re-attach) but expires: if no echo ever
  // comes (detach of an already-detached target), a stale expectation
  // must not swallow a genuine external detach minutes later.
  expectDetachEcho(tabId) {
    const token = { timer: null };
    let queue = this.expectedDetachEchoes.get(tabId);
    if (!queue) {
      queue = [];
      this.expectedDetachEchoes.set(tabId, queue);
    }
    queue.push(token);
    token.timer = this.timers.setTimeout(() => this.cancelDetachEcho(tabId, token), 5_000);
    return token;
  }

  cancelDetachEcho(tabId, token) {
    const queue = this.expectedDetachEchoes.get(tabId);
    if (!queue) return;
    const idx = queue.indexOf(token);
    if (idx >= 0) queue.splice(idx, 1);
    if (queue.length === 0) this.expectedDetachEchoes.delete(tabId);
    if (token.timer != null) {
      this.timers.clearTimeout(token.timer);
      token.timer = null;
    }
  }

  consumeDetachEcho(tabId) {
    const queue = this.expectedDetachEchoes.get(tabId);
    if (!queue || queue.length === 0) return false;
    const token = queue.shift();
    if (queue.length === 0) this.expectedDetachEchoes.delete(tabId);
    if (token.timer != null) this.timers.clearTimeout(token.timer);
    return true;
  }

  // adapter.debuggerDetach with echo accounting: register the expected
  // echo before the call (it may fire synchronously inside it), cancel
  // the expectation if the call fails (no echo is coming then).
  async detachTab(tabId) {
    const echo = this.expectDetachEcho(tabId);
    try {
      await this.adapter.debuggerDetach(tabId);
    } catch (e) {
      this.cancelDetachEcho(tabId, echo);
      throw e;
    }
  }

  // Attach (or reuse) the debugger session for a claimed tab. Reuse across
  // one send flow (snapshot->click->fill) is the point of idle detach: the
  // infobar must not flash per operation.
  async ensureAttached(site, tabId) {
    for (;;) {
      this.assertNotPaused(tabId);
      // Reconcile (SW-startup leftover detach) and ensureAttached are
      // mutually exclusive: attaching into a reconcile detach, or
      // reconcile detaching a just-attached session, both corrupt state.
      if (this.reconcilePromise) {
        await this.reconcilePromise.catch(() => {});
        continue;
      }
      const existing = this.sessions.get(site);
      if (existing && existing.tabId === tabId && !existing.closing && !existing.dead) {
        this.bindPendingRequests(existing);
        if (existing.attaching) await existing.attaching;
        if (this.sessions.get(site) === existing && existing.attached
          && !existing.closing && !existing.dead) {
          // Reuse path re-checks the URL too: the tab may have left the
          // site while the attach sat idle.
          try {
            await this.requireSiteTab(site, tabId);
          } catch (e) {
            await this.detachSession(existing, 'release').catch(() => {});
            throw e;
          }
          if (this.sessions.get(site) === existing && existing.attached
            && !existing.closing && !existing.dead) {
            // Rebind to the current generation: an in-site navigation
            // while idle already cleared refs and updated this in
            // noteNavigation; a missed report is caught by the URL
            // recheck above, so adopting the current gen is safe here.
            existing.navGeneration = this.navGeneration(tabId);
            return existing;
          }
          continue;
        }
        if (!existing.attached && !existing.closing && !existing.dead) {
          // Defensive: a session that is neither attached nor attaching
          // nor closing must be torn down, not looped on forever.
          await this.detachSession(existing, 'release').catch(() => {});
        }
        continue; // session died while attaching: loop and start fresh
      }
      // A self-initiated detach or another session's attach for this tab
      // may still be in flight: wait it out so Chrome never sees attach
      // racing detach/attach on the same tab.
      const pending = [
        ...(this.detaching.get(tabId) || []),
        ...(this.attachingTabs.get(tabId) || []),
      ];
      if (pending.length) {
        await Promise.allSettled(pending);
        continue;
      }
      if (existing) {
        await this.detachSession(existing, 'release');
        continue;
      }
      break;
    }
    this.assertNotPaused(tabId);
    await this.requireSiteTab(site, tabId);
    this.assertNotPaused(tabId);
    // The URL check awaited: reconcile/a detach/a competing ensure may
    // have started meanwhile. Re-validate before creating the session.
    if (this.reconcilePromise || this.sessions.has(site)
      || this.detaching.has(tabId) || this.attachingTabs.has(tabId)) {
      return this.ensureAttached(site, tabId);
    }
    this.assertNotPaused(tabId);
    const session = {
      site,
      tabId,
      // Navigation generation this session is bound to (P0-6): bumped by
      // noteNavigation on document navigation; off-site kills the
      // session instead of rebinding it.
      navGeneration: this.navGeneration(tabId),
      attached: false,
      attaching: null,
      closing: false, // detachSession requested while attaching
      dead: false, // external detach landed while attaching
      deadReason: null,
      refs: new Map(), // ref -> backendDOMNodeId, this attach only (§6)
      pendingSends: new Set(), // detach rejects these at once (browse idea)
      inFlight: 0,
      idleTimer: null,
      // Hub asked to keep this tab attached after a recovery (focus emulation stays on: muse's app
      // tears its runtime down again in a hidden tab the moment the debugger leaves, 2026-12-26). A window
      // ends at keepAttachedUntil; keepPermanent (0.4.46) means keepAttachedUntil === Infinity instead.
      keepAttachedUntil: 0,
      keepPermanent: false,
    };
    this.sessions.set(site, session);
    // Requests that began before this session existed (including the
    // one creating it) hold its idle timer from here on.
    this.bindPendingRequests(session);
    session.attaching = (async () => {
      try {
        // Bounded attach: a hung attach IPC must not stall the site
        // queue; a late-landing attach self-detaches (not owned).
        let attachTimer = null;
        const attachP = Promise.resolve().then(() => {
          this.assertNotPaused(tabId);
          return this.adapter.debuggerAttach(tabId);
        });
        try {
          await Promise.race([attachP, new Promise((_, reject) => {
            attachTimer = this.timers.setTimeout(
              () => reject(new Error(`debugger attach timeout after ${ATTACH_TIMEOUT_MS}ms`)),
              ATTACH_TIMEOUT_MS);
          })]);
        } catch (e) {
          attachP.then(() => {
            const owned = [...this.sessions.values()].some((x) => x !== session && x.tabId === tabId);
            if (!owned) this.detachTab(tabId).catch(() => {});
          }, () => {});
          throw e;
        } finally {
          if (attachTimer != null) this.timers.clearTimeout(attachTimer);
        }
        session.attached = true;
        // DOM/Accessibility domains must be enabled before node ids and
        // the AX tree are reliable; Page for layout metrics (viewport).
        for (const method of ['DOM.enable', 'Accessibility.enable', 'Page.enable']) {
          this.assertNotPaused(tabId);
          await this.send(session, method, {});
        }
        this.assertNotPaused(tabId);
        // Completion validation: still the current session, not closing
        // (release raced the attach), not externally detached, and the
        // tab still on-site. Anything else self-detaches below instead
        // of leaking an attach nobody owns or reporting attached:true
        // for a session that is already gone.
        if (session.dead) {
          throw new ExtError('tab_gone', `debugger session detached while attaching (${session.deadReason || 'external'})`);
        }
        if (session.closing || this.sessions.get(site) !== session) {
          throw new ExtError('tab_gone', 'debugger session closed while attaching');
        }
        await this.requireSiteTab(site, tabId);
        if (session.dead || session.closing || this.sessions.get(site) !== session) {
          throw new ExtError('tab_gone', 'debugger session closed while attaching');
        }
      } catch (e) {
        const wasCurrent = this.sessions.get(site) === session;
        if (wasCurrent) this.sessions.delete(site);
        const wasAttached = session.attached;
        session.attached = false;
        if (wasAttached) {
          // Self-detach the half-enabled / superseded attach — unless a
          // newer session for the same tab now owns the Chrome attach,
          // in which case detaching by tabId would kill theirs.
          const ownedByOther = [...this.sessions.values()].some((s) => s.tabId === tabId);
          if (!ownedByOther) await this.detachTab(tabId).catch(() => {});
        }
        if (!(e instanceof ExtError)) {
          this.logEvent?.('warn', 'debugger',
            `debugger attach 失败 ${site} tab ${tabId}：${e?.message || e}`);
        }
        if (e instanceof ExtError) throw e;
        throw wasAttached ? classifyDebuggerFailure(e) : classifyAttachFailure(e);
      }
      this.logEvent?.('info', 'debugger', `debugger attach ${site} tab ${tabId}`);
      this.sendEvent('attach', { site, attached: true });
    })();
    this.registerTabWork(this.attachingTabs, tabId, session.attaching);
    try {
      await session.attaching;
    } finally {
      session.attaching = null;
    }
    if (this.sessions.get(site) !== session || !session.attached
      || session.closing || session.dead) {
      throw new ExtError('tab_gone', 'debugger session closed while attaching');
    }
    // No idle timer here: the caller's endRequest arms it, so a first
    // attach cannot idle-detach while its own request is still running.
    return session;
  }

  async send(session, method, params) {
    // Track pending CDP sends so detach (ours or DevTools takeover)
    // rejects them immediately instead of hanging to method cap.
    let entry;
    const detached = new Promise((_, reject) => { entry = { reject }; });
    session.pendingSends?.add(entry);
    try {
      return await Promise.race([
        this.adapter.debuggerSend(session.tabId, method, params), detached]);
    } finally {
      session.pendingSends?.delete(entry);
    }
  }

  rejectPendingSends(session, reason) {
    for (const entry of session.pendingSends || []) {
      entry.reject(new ExtError('tab_gone', `debugger detached (${reason})`));
    }
    session.pendingSends?.clear();
  }

  // Single detach path: clear state first (refs die with the attach, §6),
  // then detach best-effort and emit the attach event with the reason.
  // The in-flight detach is registered in this.detaching before calling
  // Chrome so ensureAttached/reconcile wait it out; the onDetach echo is
  // accounted separately (expectedDetachEchoes) so a late echo cannot
  // kill a newer session and a genuine detach is not swallowed.
  async detachSession(session, reason) {
    if (session.detaching) return session.detaching;
    // Mark closing synchronously: an attach still in flight checks this
    // at completion and self-detaches instead of emitting attached:true
    // into a session that is already being torn down.
    session.closing = true;
    const work = (async () => {
      if (session.attaching) await session.attaching.catch(() => {});
      const wasCurrent = this.sessions.get(session.site) === session;
      if (wasCurrent) this.sessions.delete(session.site);
      this.clearIdle(session);
      session.refs.clear();
      const wasAttached = session.attached;
      session.attached = false;
      this.rejectPendingSends(session, reason);
      if (!wasAttached) return;
      try {
        await this.detachTab(session.tabId);
      } catch {
        // Already detached (DevTools took over, tab closed): state is
        // clear either way, and the event below is what the hub needs.
      }
      if (wasCurrent) {
        this.logEvent?.('info', 'debugger',
          `debugger detach ${session.site} tab ${session.tabId}（${reason}）`);
        this.sendEvent('attach', { site: session.site, attached: false, reason });
      }
    })();
    session.detaching = work;
    this.registerTabWork(this.detaching, session.tabId, work);
    try {
      await work;
    } finally {
      session.detaching = null;
    }
  }

  // SW restart reconciliation (protocol §6): sessions are in-memory but a
  // Chrome-side attach survives SW recycling. On startup, detach any
  // muse/hark target still attached; the next request re-attaches on
  // demand. Simpler and safer than guessing Chrome's repeat-attach
  // semantics (a blind re-attach could misreport debugger_busy).
  // Concurrent reconcile calls share one run, and ensureAttached waits
  // for it (mutual exclusion above).
  async reconcile() {
    if (this.reconcilePromise) return this.reconcilePromise;
    const run = (async () => {
      if (typeof this.adapter.debuggerGetTargets !== 'function') return;
      let targets;
      try {
        targets = await this.adapter.debuggerGetTargets();
      } catch (e) {
        this.log(`debugger 对账失败：${e.message}`);
        return;
      }
      for (const target of targets || []) {
        if (!target?.attached || target.tabId == null) continue;
        if (!siteForUrl(target.url)) continue;
        if ([...this.sessions.values()].some((s) => s.tabId === target.tabId)) continue;
        // Someone is already detaching/attaching this tab: that work
        // owns the outcome; a second detach would double-count echoes.
        if (this.detaching.has(target.tabId) || this.attachingTabs.has(target.tabId)) continue;
        const work = this.detachTab(target.tabId).catch(() => {});
        this.registerTabWork(this.detaching, target.tabId, work);
        await work;
      }
    })();
    this.reconcilePromise = run;
    try {
      await run;
    } finally {
      if (this.reconcilePromise === run) this.reconcilePromise = null;
    }
  }

  async detachSite(site, reason = 'release') {
    const session = this.sessions.get(site);
    if (session) await this.detachSession(session, reason);
  }

  // A self-detach may omit its echo. Once a new session exists, a token
  // alone cannot distinguish a delayed echo from a real user cancellation.
  // Check ownership via a read-only command (getTargets.attached includes
  // other debuggers). Block reattach/reload until that check settles.
  async verifyDetachEcho(session) {
    const { tabId, site } = session;
    this.detachChecks.set(tabId, session);
    let timer;
    try {
      await Promise.race([
        this.adapter.debuggerSend(tabId, 'Page.getLayoutMetrics', {}),
        new Promise((_, reject) => { timer = this.timers.setTimeout(reject, 1500); }),
      ]);
    } catch {
      if (this.detachChecks.get(tabId) !== session) return;
      this.onUserCancel(tabId, site);
      // A timeout does not prove Chrome detached. Clean up our session too.
      if (this.sessions.get(site) === session) {
        this.detachSession(session, 'canceled_by_user').catch(() => {});
      }
    } finally {
      if (timer != null) this.timers.clearTimeout(timer);
      if (this.detachChecks.get(tabId) === session) this.detachChecks.delete(tabId);
    }
  }

  onExternalDetach(tabId, chromeReason) {
    if (chromeReason === 'canceled_by_user' && this.consumeDetachEcho(tabId)) {
      const current = [...this.sessions.values()].find((s) => s.tabId === tabId);
      if (!current) return;
      if (current.attached && !this.detachChecks.has(tabId)) return this.verifyDetachEcho(current);
      // Still attaching, or another ambiguous event: fail closed below.
    }
    this.detachChecks.delete(tabId);
    let canceledSite = null;
    for (const session of [...this.sessions.values()]) {
      if (session.tabId !== tabId) continue;
      const reason = EXTERNAL_DETACH_REASONS[chromeReason] || 'canceled_by_user';
      if (reason === 'canceled_by_user') canceledSite = session.site;
      const wasAttached = session.attached;
      session.dead = true;
      session.deadReason = reason;
      this.rejectPendingSends(session, reason);
      this.sessions.delete(session.site);
      this.clearIdle(session);
      session.refs.clear();
      session.attached = false;
      if (wasAttached) {
        this.logEvent?.('warn', 'debugger',
          `debugger 外部 detach ${session.site} tab ${tabId}（${reason}）`);
        this.sendEvent('attach', { site: session.site, attached: false, reason });
      }
    }
    if (chromeReason === 'canceled_by_user') {
      this.onUserCancel(tabId, canceledSite);
    }
  }

  // Last-resort muse/hark sleep recovery (protocol §4 recover_runtime).
  // Daily eval stays unattached. Only the hub may call this, only after
  // conventional reload self-heal failed (runtime teardown) or repeated
  // executeScript timeouts prove a hung/frozen renderer. Attach is brief:
  // lifecycle/focus emulation, probe, reload while attached if needed,
  // probe again, then detach. No Page.bringToFront / focus steal.
  async recoverRuntime(site, tabId, opts = {}) {
    const reason = opts.reason;
    if (!['muse', 'hark'].includes(site) || !RUNTIME_RECOVERY_REASONS.has(reason)) {
      throw new ExtError('invalid_params', 'recover_runtime only allows muse/hark sleep recovery');
    }
    this.assertNotPaused(tabId);
    const now = this.now();
    const previous = this.runtimeRecoveries.get(site);
    const existing = previous?.tabId === tabId ? previous : null;
    if (existing?.promise) {
      const shared = await existing.promise;
      this.assertNotPaused(tabId);
      return { ...shared, coalesced: true };
    }
    if (existing && now - existing.startedAt < recoveryCooldownMs(reason)) {
      const skipped = {
        recovered: false, skipped: true, reason, triggerCount: opts.triggerCount || 0,
        stage: 'cooldown', attach: 'not_attempted', commands: [], probes: [],
        reload: false, detach: 'not_needed',
        error: { code: 'recovery_cooldown', message: 'debugger recovery cooldown' },
        tab: await opts.tabState?.().catch(() => null),
      };
      this.logRecovery(site, tabId, skipped, 0);
      return skipped;
    }
    const entry = { tabId, promise: null, startedAt: now };
    entry.promise = this.recoverRuntimeOnce(site, tabId, opts)
      // A tab_active skip attached nothing: it must not start the 60 s cooldown a real attempt needs.
      .then((r) => { if (r?.stage === 'tab_active' && this.runtimeRecoveries.get(site) === entry) this.runtimeRecoveries.delete(site); return r; })
      .finally(() => { if (this.runtimeRecoveries.get(site) === entry) entry.promise = null; });
    this.runtimeRecoveries.set(site, entry);
    return entry.promise;
  }

  // A document-level navigation gives the page a fresh runtime situation: the 60 s cooldown that guards
  // against attach storms on a frozen tab must not block the hub's post-landing boot. 2026-12-26: two hub
  // navigations <60 s apart — the second page sat never-created for up to a minute because this cooldown
  // answered `skipped` in 14 ms. Never clears an in-flight recovery (single-flight stays).
  resetRecoveryCooldown(site) {
    const existing = this.runtimeRecoveries.get(site);
    if (existing?.promise) return false;
    return this.runtimeRecoveries.delete(site);
  }

  logRecovery(site, tabId, r, ms) {
    const cmd = (method) => {
      const hits = (r.commands || []).filter((c) => c.method === method);
      if (!hits.length) return 'not_attempted';
      if (hits.some((c) => c.ok)) return 'ok';
      if (hits.every((c) => c.unsupported)) return 'unsupported';
      return 'error';
    };
    const tab = r.tab || {};
    const line = `op=debugger_recovery site=${site} tab=${tabId} reason=${r.reason}`
      + ` trigger_count=${r.triggerCount || 0} result=${r.recovered ? 'recovered' : (r.skipped ? 'skipped' : 'failed')}`
      + ` stage=${r.stage || ''} attach=${r.attach || ''}`
      + ` lifecycle=${cmd('Page.setWebLifecycleState')} focus=${cmd('Emulation.setFocusEmulationEnabled')}`
      + ` reload=${!!r.reload} probe=${(r.probes || []).some((p) => p.ok) ? 'ok' : 'failed'}`
      + ` detach=${r.detach || ''} discarded=${tab.discarded ?? 'unknown'} frozen=${tab.frozen ?? 'unknown'}`
      + ` active=${tab.active ?? 'unknown'} lastAccessed=${tab.lastAccessed ?? 'unknown'} ms=${ms}`
      + (r.error ? ` error_code=${r.error.code || ''}` : '');
    this.logEvent?.(r.recovered ? 'info' : 'warn', 'debugger', line);
    this.log(line);
  }

  async recoveryCommand(session, phase, method, params, commands) {
    const timeoutMs = 5_000;
    let timer = null;
    try {
      await Promise.race([
        this.send(session, method, params),
        new Promise((_, reject) => {
          timer = this.timers.setTimeout(
            () => reject(new Error(`${method} timeout after ${timeoutMs}ms`)), timeoutMs);
        }),
      ]);
      commands.push({ phase, method, ok: true });
      return true;
    } catch (e) {
      const message = e?.message || String(e);
      const unsupported = /was not found|wasn't found|method not found|not implemented|unsupported|not supported|unknown method|does not exist/i.test(message);
      commands.push({ phase, method, ok: false, unsupported, error: message });
      return false;
    } finally {
      if (timer != null) this.timers.clearTimeout(timer);
    }
  }

  async recoverRuntimeOnce(site, tabId, opts) {
    const started = this.now();
    const result = {
      recovered: false, reason: opts.reason, triggerCount: opts.triggerCount || 0,
      stage: 'attach', attach: 'not_attempted', commands: [], probes: [],
      reload: false, detach: 'not_needed', tab: null,
    };
    const request = this.beginRequest(site);
    let session = null;
    let createdAttach = false;
    let reusedAttach = false;
    let focusEnabled = false;
    try {
      result.tab = await opts.tabState?.().catch(() => null);
      const checkClaim = () => {
        this.assertNotPaused(tabId);
        if (opts.current && !opts.current()) throw new ExtError('claim_changed', 'claim changed during recovery');
      };
      checkClaim();
      if (opts.skipIfActive && result.tab?.active !== false) {
        result.skipped = true;
        result.stage = 'tab_active';
        result.attach = 'not_attempted';
        result.detach = 'not_needed';
        result.error = { code: 'tab_active', message: 'tab is active (the user is looking at it); recovery skipped, nothing attached' };
        return result;
      }
      if (opts.abandoned?.()) {
        result.skipped = true;
        result.stage = 'abandoned_before_attach';
        result.error = { code: 'abandoned', message: 'recovery request abandoned before attach' };
        return result;
      }
      const before = this.sessions.get(site);
      const alreadyAttached = reusedAttach = !!(before?.attached && before.tabId === tabId && !before.closing && !before.dead);
      try {
        session = await this.ensureAttached(site, tabId);
      } catch (e) {
        const err = e instanceof ExtError ? e : classifyAttachFailure(e);
        result.attach = 'failed';
        result.error = { code: err.code || 'internal', message: err.message || String(err) };
        return result;
      }
      createdAttach = !alreadyAttached;
      result.attach = alreadyAttached ? 'reused' : 'attached';

      const applyWake = async (phase) => {
        checkClaim();
        await this.recoveryCommand(session, phase, 'Page.setWebLifecycleState',
          { state: 'active' }, result.commands);
        if (await this.recoveryCommand(session, phase, 'Emulation.setFocusEmulationEnabled',
          { enabled: true }, result.commands)) focusEnabled = true;
      };
      const probe = async (phase) => {
        checkClaim();
        result.stage = phase;
        try {
          const p = await opts.probe(phase);
          checkClaim();
          const ok = p?.ok === true;
          result.probes.push({ phase, ok, ...(p?.error ? { error: String(p.error) } : {}) });
          return ok;
        } catch (e) {
          result.probes.push({ phase, ok: false, error: e?.message || String(e) });
          return false;
        }
      };

      await applyWake('before_probe');
      if (await probe('probe')) {
        result.recovered = true;
        result.stage = 'probe';
      } else if (!opts.abandoned?.()) {
        checkClaim();
        result.stage = 'reload';
        try {
          this.assertNotPaused(tabId);
          await opts.reload();
          result.reload = true;
        } catch (e) {
          result.error = { code: e?.code || 'reload_failed', message: e?.message || String(e) };
        }
        if (result.reload) {
          // Reload may clear lifecycle/focus emulation; reapply before
          // probing the rebuilt page. The debugger stays attached.
          if (this.sessions.get(site) === session && session.attached) {
            await applyWake('after_reload');
          }
          if (await probe('probe_after_reload')) {
            result.recovered = true;
            result.stage = 'probe_after_reload';
            delete result.error;
          } else if (!result.error) {
            result.error = { code: 'runtime_not_recovered', message: 'site still unavailable after debugger recovery' };
          }
        }
      } else {
        result.stage = 'abandoned_after_attach';
        result.error = { code: 'abandoned', message: 'recovery request abandoned after attach' };
      }
      result.tab = await opts.tabState?.().catch(() => result.tab);
      checkClaim();
      return result;
    } catch (e) {
      result.recovered = false;
      result.error = { code: e?.code || 'internal' };
      throw e;
    } finally {
      // keepAttachedMs (hub, muse): a recovered hidden tab loses its runtime again as soon as the debugger
      // leaves (2026-12-26: recovered -> detached -> "runtime not found" 4 s later). Keep the session
      // attached with focus emulation on for the requested window (cap KEEP_WINDOW_MAX_MS), or permanently
      // when the hub asks for KEEP_PERMANENT_MS (0.4.46). Window: any debugger request re-arms the idle
      // timer from the window's end; permanent: only the claim ending, the tab going, the user canceling /
      // DevTools, or KEEP_HUB_GONE_MS without a hub (see hubDisconnected).
      const wantedKeepMs = Math.max(0, Number(opts.keepAttachedMs) || 0);
      // Permanent is sticky: a session already kept permanently (hub reconnect with an older keep value)
      // is never downgraded to a window; only hubDisconnected/detach end it.
      const permanent = keepIsPermanent(wantedKeepMs) || session?.keepAttachedUntil === Infinity;
      const keepMs = permanent ? KEEP_PERMANENT_MS : Math.min(KEEP_WINDOW_MAX_MS, wantedKeepMs);
      // A session that was already attached (kept by an earlier recovery, attachment surviving a hub
      // restart) gets its window extended instead of being left to the idle timer (0.4.44: the reconnect
      // re-attach found the old session, "reused" it and left_attached_idle → detached 8 s later).
      const keep = result.recovered && keepMs > 0 && session && focusEnabled && (createdAttach || reusedAttach)
        && this.sessions.get(site) === session && session.attached && !session.closing && !session.dead;
      if (keep) {
        session.keepAttachedUntil = permanent ? Infinity : Math.max(session.keepAttachedUntil || 0, this.now() + keepMs);
        session.keepPermanent = permanent;
        result.detach = 'kept_attached';
        result.keepAttachedMs = keepMs;
        result.keepPermanent = permanent;
        this.armIdle(session);
      } else {
      if (session && focusEnabled && this.sessions.get(site) === session && session.attached) {
        await this.recoveryCommand(session, 'cleanup', 'Emulation.setFocusEmulationEnabled',
          { enabled: false }, result.commands).catch(() => false);
      }
      if (session && createdAttach) {
        if (this.sessions.get(site) === session && session.attached) {
          await this.detachSession(session, 'recovery_done').catch(() => {});
          result.detach = 'detached';
        } else {
          result.detach = 'already_detached';
        }
      } else if (session) {
        result.detach = 'left_attached_idle';
      }
      }
      this.endRequest(request);
      this.logRecovery(site, tabId, result, Math.max(0, this.now() - started));
    }
  }

  // Navigation kills refs even though the attach survives (protocol §6).
  invalidateRefs(tabId) {
    for (const session of this.sessions.values()) {
      if (session.tabId === tabId) session.refs.clear();
    }
  }

  // ---- navigation generation (P0-6) ----

  navGeneration(tabId) {
    return this.navGenerations.get(tabId)?.gen || 0;
  }

  // Synchronous navigation bookkeeping, called from the background glue
  // (via TabManager) in the event handler itself — before any await, so
  // an operation that resumes after this tick always sees the bump.
  // phase: 'before' (webNavigation.onBeforeNavigate, earliest, target URL
  // known before the document is replaced), 'updated' (tabs.onUpdated
  // url change) or 'committed' (webNavigation.onCommitted, final URL
  // after redirects). 'before' and 'committed' always bump: an operation
  // that captured the generation between them is mid-navigation and must
  // abort at its irreversible step. 'updated' is the redundant middle
  // report of a navigation already counted (or about to commit), so a
  // same-URL 'updated' within 1 s of the last bump does not bump again —
  // otherwise a late onUpdated landing after onCommitted would abort
  // operations that legitimately started on the settled document. A
  // same-URL reload still bumps via its 'before'/'committed' reports.
  // Same-document (pushState) navigation bumps nothing (see header).
  //
  // Off-site: the session is invalidated in this same tick (dead flag,
  // refs cleared, pending CDP sends rejected, detach started) rather
  // than waiting for the async claim cleanup in TabManager.dropClaim,
  // which is what left the probe->press window open. The attach event
  // keeps the existing 'release' reason dropClaim used for off-site
  // navigation, so the hub protocol does not change.
  // Returns {generation, bumped}.
  noteNavigation(tabId, url, { sameDocument = false, phase = 'updated' } = {}) {
    if (sameDocument) return { generation: this.navGeneration(tabId), bumped: false };
    const prev = this.navGenerations.get(tabId);
    const now = this.now();
    const redundantUpdate = phase === 'updated' && prev
      && prev.url === url && now - prev.at < 1_000;
    let entry = prev;
    if (!redundantUpdate) {
      entry = { gen: (prev?.gen || 0) + 1, url, at: now };
      this.navGenerations.set(tabId, entry);
    }
    for (const session of [...this.sessions.values()]) {
      if (session.tabId !== tabId) continue;
      if (siteForUrl(url) !== session.site) {
        this.killSessionForNavigation(session);
      } else if (!redundantUpdate) {
        // In-site: attach survives (§6 / recovery reload / keepAttached),
        // refs die with the old document, session rebinds to the new gen.
        session.refs.clear();
        session.navGeneration = entry.gen;
      }
    }
    return { generation: entry.gen, bumped: !redundantUpdate };
  }

  // Mark a session unusable *now* and start its detach. detachSession's
  // synchronous prologue (closing=true, map removal and detach IPC when
  // not still attaching) runs before this returns; the dead flag and
  // pending-send rejection cover the still-attaching case, whose
  // completion validation then self-detaches instead of resurrecting.
  killSessionForNavigation(session) {
    session.refs.clear();
    session.dead = true;
    session.deadReason = 'navigated_off_site';
    this.rejectPendingSends(session, 'navigated_off_site');
    this.clearIdle(session);
    this.detachSession(session, 'release').catch(() => {});
  }

  // Tab closed: same synchronous invalidation, and the generation entry
  // goes with the tab (a recycled tabId must not inherit it).
  onTabRemoved(tabId) {
    for (const session of [...this.sessions.values()]) {
      if (session.tabId !== tabId) continue;
      session.refs.clear();
      session.dead = true;
      session.deadReason = 'tab_gone';
      this.rejectPendingSends(session, 'tab_gone');
      this.clearIdle(session);
      // Detach/event stay with TabManager.dropClaim ('tab_gone' reason);
      // only the invalidation has to be synchronous here.
    }
    this.navGenerations.delete(tabId);
  }

  navAbortError(session, what) {
    return new ExtError('tab_gone',
      `claimed tab for ${session.site} navigated during ${what}; aborted before acting on the new page`);
  }

  // Re-validate immediately before an irreversible action (or before
  // returning a snapshot): the session must still be the current one for
  // its site, the tab's navigation generation must not have moved since
  // the operation captured it, and the tab URL must still belong to the
  // site. The URL read is the only await; the generation/session checks
  // run again synchronously after it, and callers dispatch their CDP
  // action with no further await in between, so no navigation event can
  // interleave between the final check and the dispatch being initiated.
  // An off-site URL found here (navigation event missed or not yet
  // delivered) kills the session on the spot, same as noteNavigation.
  async assertNavCurrent(session, generation, what) {
    const checkSync = () => {
      if (this.sessions.get(session.site) !== session || !session.attached
        || session.closing || session.dead) {
        throw this.navAbortError(session, what);
      }
      if (this.navGeneration(session.tabId) !== generation) {
        throw this.navAbortError(session, what);
      }
    };
    checkSync();
    if (typeof this.adapter.getTab === 'function') {
      const tab = await this.adapter.getTab(session.tabId).catch(() => null);
      if (!tab || siteForUrl(tab.url) !== session.site) {
        if (tab) this.noteNavigation(session.tabId, tab.url, { phase: 'updated' });
        throw this.navAbortError(session, what);
      }
    }
    checkSync();
  }

  // assertNavCurrent without a debugger session (cross-machine upload
  // commit acts through page eval, not CDP): generation + URL only.
  async assertTabNavCurrent(site, tabId, generation, what) {
    const abort = () => new ExtError('tab_gone',
      `claimed tab for ${site} navigated during ${what}; aborted before acting on the new page`);
    if (this.navGeneration(tabId) !== generation) throw abort();
    if (typeof this.adapter.getTab === 'function') {
      const tab = await this.adapter.getTab(tabId).catch(() => null);
      if (!tab || siteForUrl(tab.url) !== site) {
        if (tab) this.noteNavigation(tabId, tab.url, { phase: 'updated' });
        throw abort();
      }
    }
    if (this.navGeneration(tabId) !== generation) throw abort();
  }

  // ---- target resolution (explicit ref | selector, protocol §4) ----

  // Ref lookup happens before any attach: a ref from a detached session is
  // stale_ref, and re-attaching just to fail would flash the infobar.
  refBackend(site, ref) {
    const session = this.sessions.get(site);
    const backend = session?.attached ? session.refs.get(ref) : undefined;
    if (!backend) {
      throw new ExtError('stale_ref', `ref ${String(ref).slice(0, 32)} is stale or unknown; take a fresh snapshot`);
    }
    return backend;
  }

  async querySelector(session, selector) {
    let rootId;
    try {
      const doc = await this.send(session, 'DOM.getDocument', { depth: 0 });
      rootId = doc?.root?.nodeId;
      const found = await this.send(session, 'DOM.querySelector', { nodeId: rootId, selector });
      return found?.nodeId || 0;
    } catch (e) {
      if (/query|selector|syntax/i.test(e?.message || '')) {
        throw new ExtError('invalid_params', `selector does not parse: ${selector}`);
      }
      throw classifyDebuggerFailure(e);
    }
  }

  async selectorBackend(session, selector) {
    const nodeId = await this.querySelector(session, selector);
    if (!nodeId) throw new ExtError('invalid_params', `selector not found: ${selector}`);
    let described;
    try {
      described = await this.send(session, 'DOM.describeNode', { nodeId });
    } catch (e) {
      throw classifyDebuggerFailure(e);
    }
    const backend = described?.node?.backendNodeId;
    if (!backend) throw new ExtError('invalid_params', `selector not found: ${selector}`);
    return backend;
  }

  // Validate the ref|selector pair. Returns { ref } or { selector } or {}
  // (press with no target). Attach + resolution happen in resolveTarget.
  targetOf(params, { required = true } = {}) {
    const { ref, selector } = params || {};
    if (ref != null && selector != null) {
      throw new ExtError('invalid_params', 'pass ref or selector, not both');
    }
    if (ref != null) {
      if (typeof ref !== 'string' || !REF_RE.test(ref)) {
        throw new ExtError('stale_ref', `ref ${String(ref).slice(0, 32)} is stale or unknown; take a fresh snapshot`);
      }
      return { ref };
    }
    if (selector != null) {
      if (typeof selector !== 'string' || !selector) {
        throw new ExtError('invalid_params', 'selector must be a non-empty string');
      }
      return { selector };
    }
    if (required) throw new ExtError('invalid_params', 'ref or selector is required');
    return {};
  }

  async resolveTarget(site, tabId, target) {
    if (target.ref) {
      const backend = this.refBackend(site, target.ref); // stale before attach
      const session = await this.ensureAttached(site, tabId);
      return { session, backend };
    }
    const session = await this.ensureAttached(site, tabId);
    const backend = await this.selectorBackend(session, target.selector);
    return { session, backend };
  }

  // Runtime.callFunctionOn on a backend node; returns the by-value result.
  async callOnNode(session, backend, functionDeclaration, args = []) {
    const resolved = await this.send(session, 'DOM.resolveNode', { backendNodeId: backend });
    const objectId = resolved?.object?.objectId;
    if (!objectId) throw new Error('cannot resolve node');
    try {
      const out = await this.send(session, 'Runtime.callFunctionOn', {
        objectId,
        functionDeclaration,
        arguments: args.map((value) => ({ value })),
        returnByValue: true,
      });
      if (out?.exceptionDetails) {
        const text = out.exceptionDetails.exception?.description
          || out.exceptionDetails.text || 'callFunctionOn failed';
        throw new Error(text);
      }
      return out?.result?.value;
    } finally {
      this.send(session, 'Runtime.releaseObject', { objectId }).catch(() => {});
    }
  }

  // ---- snapshot (protocol §4/§4.1) ----

  async snapshot(site, tabId, params = {}) {
    const maxItems = params.maxItems ?? 200;
    if (!Number.isInteger(maxItems) || maxItems <= 0) {
      throw new ExtError('invalid_params', 'maxItems must be a positive integer');
    }
    const within = params.within ?? null;
    if (within != null && (typeof within !== 'string' || !within)) {
      throw new ExtError('invalid_params', 'within must be a selector string');
    }
    const request = this.beginRequest(site);
    try {
      const session = await this.ensureAttached(site, tabId);
      // Capture after attach: navigation during attach either killed the
      // session (off-site) or settled on a document this snapshot then
      // reads consistently. Navigation after this point aborts below
      // instead of returning the new page's outline / installing refs
      // that point into it.
      const generation = this.navGeneration(tabId);
      const withinBackend = within ? await this.selectorBackend(session, within) : null;
      let tree;
      try {
        tree = await this.send(session, 'Accessibility.getFullAXTree', {});
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      await this.assertNavCurrent(session, generation, 'snapshot');
      const { outline, refs } = axOutline(tree?.nodes || [], maxItems, withinBackend);
      if (within && !outline) {
        // The selector matched a DOM node that is not in the AX tree
        // (ignored/hidden subtree): an empty outline is an error, and
        // the previous snapshot's refs must survive it.
        throw new ExtError('invalid_params', `within selector not in accessibility tree: ${within}`);
      }
      session.refs = refs;
      return { outline };
    } finally {
      this.endRequest(request);
    }
  }

  // ---- click (protocol §4: trusted for ref and selector alike) ----

  async click(site, tabId, params = {}) {
    const target = this.targetOf(params);
    const request = this.beginRequest(site);
    try {
      // Captured before target resolution: a ref/backend resolved against
      // one document must not be pressed into the next one.
      const generation = this.navGeneration(tabId);
      const { session, backend } = await this.resolveTarget(site, tabId, target);
      return await this.clickBackend(session, backend, target, generation);
    } finally {
      this.endRequest(request);
    }
  }

  async clickBackend(session, backend, target, generation) {
    // getBoxModel returns viewport coordinates: an off-screen row yields
    // out-of-viewport points and dispatchMouseEvent clicks empty space
    // while still reporting ok. Scroll first, then verify (old cdp.rs).
    await this.send(session, 'DOM.scrollIntoViewIfNeeded', { backendNodeId: backend }).catch(() => {});
    let model;
    try {
      model = await this.send(session, 'DOM.getBoxModel', { backendNodeId: backend });
    } catch (e) {
      if (/could not compute box model/i.test(e?.message || '')) {
        throw new ExtError('not_actionable', 'element is hidden (no box model)');
      }
      if (/no node with given id/i.test(e?.message || '')) throw nodeGoneError(target);
      return this.domClick(session, backend, generation); // CDP failure: DOM fallback
    }
    const quad = model?.model?.content;
    if (!Array.isArray(quad) || quad.length !== 8) {
      throw new ExtError('not_actionable', 'element is hidden (no box model)');
    }
    const xs = [quad[0], quad[2], quad[4], quad[6]];
    const ys = [quad[1], quad[3], quad[5], quad[7]];
    if (Math.max(...xs) - Math.min(...xs) <= 0 || Math.max(...ys) - Math.min(...ys) <= 0) {
      throw new ExtError('not_actionable', 'element is hidden (zero-size box)');
    }
    const x = (quad[0] + quad[4]) / 2;
    const y = (quad[1] + quad[5]) / 2;

    let viewport;
    try {
      viewport = await this.viewportSize(session);
    } catch {
      return this.domClick(session, backend, generation);
    }
    if (!clickPointOnScreen(x, y, viewport.w, viewport.h)) {
      throw new ExtError('not_actionable', `element is hidden (click point ${Math.round(x)},${Math.round(y)} outside viewport ${viewport.w}x${viewport.h})`);
    }

    let probe;
    try {
      probe = await this.callOnNode(session, backend, CLICK_PROBE, [x, y]);
    } catch {
      return this.domClick(session, backend, generation);
    }
    if (probe === 'hidden') throw new ExtError('not_actionable', 'element is hidden (not visible)');
    if (probe === 'disabled') throw new ExtError('not_actionable', 'element is covered by its disabled state');
    if (probe !== 'ok') throw new ExtError('not_actionable', 'element is covered by another element at the click point');

    // Trusted click. DOM fallback only if no press was attempted: a
    // mousePressed dispatch that reports failure may still have pressed
    // (the error can surface after the event landed), so falling back
    // then could double-click.
    try {
      await this.send(session, 'Input.dispatchMouseEvent', { type: 'mouseMoved', x, y, button: 'none' });
    } catch {
      return this.domClick(session, backend, generation);
    }
    // Irreversible step: re-validate generation + site URL after the
    // probe/move awaits, with no await between this check and the
    // mousePressed dispatch below (P0-6). A navigation abort here must
    // not fall back to a DOM click on the new page.
    await this.assertNavCurrent(session, generation, 'click');
    try {
      await this.send(session, 'Input.dispatchMouseEvent', { type: 'mousePressed', x, y, button: 'left', clickCount: 1 });
      await this.send(session, 'Input.dispatchMouseEvent', { type: 'mouseReleased', x, y, button: 'left', clickCount: 1 });
    } catch (e) {
      throw classifyDebuggerFailure(e);
    }
    return {}; // via is only present for the DOM fallback (protocol §4)
  }

  // DOM fallback still validates actionability: a blind this.click()
  // fires on hidden elements (and the fallback paths above reach here
  // precisely when the trusted probe could not run). Covered is fine —
  // bypassing coverage is the fallback's point — hidden/disabled is not.
  // The fallback click is just as irreversible as mousePressed, so it
  // gets the same navigation re-validation first (P0-6) — several
  // fallback paths are reached precisely because navigation rejected
  // the pending probe send.
  async domClick(session, backend, generation) {
    await this.assertNavCurrent(session, generation, 'click');
    let result;
    try {
      result = await this.callOnNode(session, backend, DOM_CLICK);
    } catch (e) {
      throw classifyDebuggerFailure(e);
    }
    if (result === 'hidden') throw new ExtError('not_actionable', 'element is hidden (not visible)');
    if (result === 'disabled') throw new ExtError('not_actionable', 'element is covered by its disabled state');
    if (result !== 'ok') throw classifyDebuggerFailure(new Error('DOM click fallback did not run'));
    return { via: 'dom' };
  }

  async viewportSize(session) {
    const metrics = await this.send(session, 'Page.getLayoutMetrics', {});
    // cssVisualViewport only: visualViewport is device pixels and would
    // misjudge the click point; fall back to Runtime.evaluate below.
    const vp = metrics?.cssVisualViewport;
    if (vp?.clientWidth > 0 && vp?.clientHeight > 0) {
      return { w: vp.clientWidth, h: vp.clientHeight };
    }
    const evaluated = await this.send(session, 'Runtime.evaluate', {
      expression: 'JSON.stringify({w: innerWidth, h: innerHeight})',
      returnByValue: true,
    });
    const parsed = JSON.parse(evaluated?.result?.value || '{}');
    if (!(parsed.w > 0 && parsed.h > 0)) throw new Error('no viewport size');
    return parsed;
  }

  // ---- press (protocol §4) ----

  async press(site, tabId, params = {}) {
    const spec = keySpec(params.key); // invalid_params before any side effect
    const target = this.targetOf(params, { required: false });
    const request = this.beginRequest(site);
    try {
      const generation = this.navGeneration(tabId);
      let session;
      if (target.ref || (target.selector && target.selector !== 'body')) {
        let resolved = null;
        try {
          resolved = await this.resolveTarget(site, tabId, target);
        } catch (e) {
          // Protocol §4: ref/selector focus only when resolvable. A
          // selector that does not resolve (composer not mounted yet, or
          // unparseable) must not block the key; a stale ref still fails.
          if (!target.selector || e?.code !== 'invalid_params') throw e;
        }
        if (resolved) {
          session = resolved.session;
          // Focus is best-effort: a non-focusable target still gets the
          // key at whatever holds focus (old cdp.rs press semantics).
          await this.send(session, 'DOM.focus', { backendNodeId: resolved.backend }).catch(() => {});
        } else {
          session = await this.ensureAttached(site, tabId);
        }
      } else {
        // No target, or selector "body": never focus (protocol §4).
        session = await this.ensureAttached(site, tabId);
      }
      // keyDown (Enter above all) is irreversible on whatever page now
      // holds focus: same navigation re-validation as click (P0-6).
      await this.assertNavCurrent(session, generation, 'press');
      await this.dispatchKey(session, spec);
      return {};
    } finally {
      this.endRequest(request);
    }
  }

  async dispatchKey(session, spec) {
    const base = {
      key: spec.key,
      code: spec.code,
      windowsVirtualKeyCode: spec.vk,
      nativeVirtualKeyCode: spec.vk,
      ...(spec.modifiers ? { modifiers: spec.modifiers } : {}),
    };
    try {
      await this.send(session, 'Input.dispatchKeyEvent', {
        type: 'keyDown',
        ...base,
        ...(spec.text != null ? { text: spec.text } : {}),
      });
      await this.send(session, 'Input.dispatchKeyEvent', { type: 'keyUp', ...base });
    } catch (e) {
      throw classifyDebuggerFailure(e);
    }
  }

  // ---- fill (protocol §4) ----

  async fill(site, tabId, params = {}) {
    const target = this.targetOf(params);
    const { value, submit = false, force = false } = params;
    if (typeof value !== 'string') {
      throw new ExtError('invalid_params', 'fill requires a string value');
    }
    const request = this.beginRequest(site);
    try {
      const generation = this.navGeneration(tabId);
      const { session, backend } = await this.resolveTarget(site, tabId, target);
      let probe;
      try {
        probe = await this.callOnNode(session, backend, FILL_PROBE);
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      // force skips visible/enabled checks but the target must still be
      // editable (protocol §4); readOnly counts as not editable.
      if (!probe?.editable || probe.readOnly) {
        throw new ExtError('not_actionable', 'target is hidden from text input (not editable)');
      }
      if (!force && (!probe.visible || probe.disabled)) {
        throw new ExtError('not_actionable', 'target is hidden or disabled');
      }
      await this.send(session, 'DOM.focus', { backendNodeId: backend }).catch(() => {});
      let focused = false;
      try {
        focused = (await this.callOnNode(session, backend, FILL_PROBE))?.focused === true;
      } catch { /* treated as not focused below */ }
      if (!focused) {
        // Typing into whatever else holds focus would corrupt another
        // field; force does not waive focus.
        throw new ExtError('not_actionable', 'target is hidden (could not focus)');
      }
      if (force) {
        // selectAll + Backspace deletes existing content: irreversible,
        // so it gets the navigation re-validation too (P0-6), not just
        // the insertText below.
        await this.assertNavCurrent(session, generation, 'fill');
        // force replaces existing content (relay/old-driver semantics):
        // select all + Backspace before inserting, or a retry after a
        // failed fill would send old text + new text together.
        try {
          await this.callOnNode(session, backend,
            'function() { if (this.select) this.select(); else document.execCommand("selectAll", false, null); return true; }');
        } catch (e) {
          throw classifyDebuggerFailure(e);
        }
        await this.assertNavCurrent(session, generation, 'fill');
        await this.dispatchKey(session, keySpec('Backspace'));
      }
      // Irreversible step: text goes into whatever holds focus now, so
      // re-validate after the probe/focus awaits (P0-6).
      await this.assertNavCurrent(session, generation, 'fill');
      try {
        // Multi-line values go in verbatim (protocol §4).
        await this.send(session, 'Input.insertText', { text: value });
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      if (submit) {
        await this.assertNavCurrent(session, generation, 'fill');
        // Enter on the focused element: keyDown carries text "\r" (§4).
        await this.dispatchKey(session, keySpec('Enter'));
      }
      return {};
    } finally {
      this.endRequest(request);
    }
  }

  // ---- upload (protocol §4) ----

  async upload(site, tabId, params = {}) {
    const { files } = params;
    const selector = params.selector ?? 'input[type=file]';
    if (!Array.isArray(files) || files.length === 0
      || files.some((f) => typeof f !== 'string' || !isAbsolutePath(f))) {
      throw new ExtError('invalid_params', 'upload files must be non-empty local absolute paths');
    }
    if (typeof selector !== 'string' || !selector) {
      throw new ExtError('invalid_params', 'upload selector must be a non-empty string');
    }
    const request = this.beginRequest(site);
    try {
      const generation = this.navGeneration(tabId);
      const session = await this.ensureAttached(site, tabId);
      let nodeId = await this.querySelector(session, selector);
      if (!nodeId) {
        // hark creates its file input on demand: click the attach button
        // (MAIN world eval, no extra attach) and look again, mirroring
        // the old CDP driver. Hub callers never pre-click. The button
        // click itself must not land on a page navigated to mid-upload.
        await this.assertNavCurrent(session, generation, 'upload');
        await this.adapter.executeScript(tabId, ATTACH_BUTTON_CLICK).catch((e) => {
          this.log(`upload 点附件按钮失败：${e.message}`);
        });
        await new Promise((r) => this.timers.setTimeout(r, 800));
        nodeId = await this.querySelector(session, selector);
      }
      if (!nodeId) throw new ExtError('invalid_params', `selector not found: ${selector}`);
      // Irreversible step (and the widest window: selector resolution
      // plus the 800 ms attach-button wait above): re-validate
      // generation + site URL before handing local paths to the page.
      await this.assertNavCurrent(session, generation, 'upload');
      try {
        // The browser process reads the local paths directly; file content
        // never crosses the extension or the WebSocket (protocol §4).
        await this.send(session, 'DOM.setFileInputFiles', { files, nodeId });
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      return {};
    } finally {
      this.endRequest(request);
    }
  }

  // ---- cross-machine upload (protocol §4) ----
  // The hub is on another LAN machine, so its temp paths mean nothing here
  // and an extension cannot write a temp file for DOM.setFileInputFiles.
  // Content therefore arrives as base64 chunks (each hub frame <= 1 MiB),
  // is accumulated in the page itself (MAIN world, window.__abUpload), and
  // commit constructs File objects and assigns them to the input via
  // DataTransfer + input/change events — the same surface a user pick
  // produces. Local browsers keep the path fast path in upload() above.

  async pageEval(tabId, expression) {
    const r = await this.adapter.executeScript(tabId, expression);
    return r?.value;
  }

  async uploadBegin(site, tabId, params = {}) {
    const files = params.files;
    const selector = params.selector ?? 'input[type=file]';
    if (!Array.isArray(files) || files.length === 0 || files.length > 16
      || files.some((f) => !f || typeof f.name !== 'string' || !f.name
        || !Number.isSafeInteger(f.size) || f.size < 0 || f.size > 32 * 1024 * 1024)) {
      throw new ExtError('invalid_params', 'upload_begin files must be [{name, size}] (<=16 files, <=32 MiB each)');
    }
    if (files.reduce((a, f) => a + f.size, 0) > 64 * 1024 * 1024) {
      throw new ExtError('invalid_params', 'upload_begin total exceeds 64 MiB');
    }
    if (typeof selector !== 'string' || !selector) {
      throw new ExtError('invalid_params', 'upload selector must be a non-empty string');
    }
    // Generation-tagged id: a bare sequence repeats after SW recycling,
    // and a stale hub-side id must never address a fresh assembly.
    const uploadId = `u-${this.uploadGeneration}-${++this.uploadSeq}`;
    const meta = files.map((f) => ({
      name: f.name, size: f.size,
      type: typeof f.type === 'string' && f.type.length <= 128 ? f.type : '',
    }));
    // A new begin supersedes every older assembly in this page (uploads
    // to one tab are sequential; leftovers are from a dead connection /
    // SW generation and would otherwise sit in page memory until expiry,
    // addressable by nobody). Clear the page store wholesale and drop
    // our same-tab records to match.
    const dropSameTab = () => {
      for (const [id, st] of [...this.uploads]) {
        if (st.tabId === tabId) this.uploads.delete(id);
      }
    };
    try {
      await this.pageEval(tabId,
        `(() => { window.__abUpload = {};`
        + `window.__abUpload[${JSON.stringify(uploadId)}] = { files: ${JSON.stringify(meta)}.map((m) => ({ ...m, parts: [], received: 0 })) };`
        + `return true; })()`);
    } catch (e) {
      // Begin failed after the page store may already have been cleared
      // (lost response): drop the new entry and our same-tab records so
      // nothing accumulates ownerless (§4).
      dropSameTab();
      await this.pageEval(tabId,
        `(() => { if (window.__abUpload) delete window.__abUpload[${JSON.stringify(uploadId)}]; return true; })()`)
        .catch(() => {});
      throw e;
    }
    dropSameTab();
    this.uploads.set(uploadId, {
      site, tabId, selector,
      files: meta.map((m) => ({ ...m, received: 0 })),
      expires: Date.now() + 5 * 60_000,
    });
    return { uploadId };
  }

  uploadState(site, tabId, params) {
    const st = this.uploads.get(params?.uploadId);
    if (!st || st.site !== site || st.tabId !== tabId || st.expires < Date.now()) {
      if (st) {
        this.uploads.delete(params.uploadId);
        // Expired/mismatched: also drop the page-side assembly, not just ours.
        this.pageEval(st.tabId,
          `(() => { if (window.__abUpload) delete window.__abUpload[${JSON.stringify(String(params?.uploadId ?? ''))}]; return true; })()`)
          .catch(() => {});
      }
      throw new ExtError('invalid_params', 'unknown or expired uploadId; restart the upload');
    }
    return st;
  }

  // Periodic sweep (background alarm, 1 min): expired assemblies are deleted
  // from the page too — expiry must not wait for a next call that may never
  // come (hub crash, disconnect, SW restart). Returns how many were swept.
  async sweepUploads(now = Date.now()) {
    let swept = 0;
    for (const [uploadId, st] of [...this.uploads]) {
      if (st.expires >= now) continue;
      this.uploads.delete(uploadId);
      swept += 1;
      await this.pageEval(st.tabId,
        `(() => { if (window.__abUpload) delete window.__abUpload[${JSON.stringify(uploadId)}]; return true; })()`)
        .catch(() => {});
    }
    return swept;
  }

  // Connection dropped: no hub will ever commit/abort these, so abort every
  // in-flight assembly locally right away instead of at expiry.
  async abortAllUploads() {
    const all = [...this.uploads];
    this.uploads.clear();
    for (const [uploadId, st] of all) {
      await this.pageEval(st.tabId,
        `(() => { if (window.__abUpload) delete window.__abUpload[${JSON.stringify(uploadId)}]; return true; })()`)
        .catch(() => {});
    }
    return all.length;
  }

  async uploadChunk(site, tabId, params = {}) {
    const st = this.uploadState(site, tabId, params);
    const { fileIndex, offset, data } = params;
    const file = st.files[fileIndex];
    // Strict base64: padding only at the very end (<= 2), length a multiple
    // of 4 — anything else is invalid_params here, not an atob throw in the
    // page surfacing as `internal`.
    if (!file || !Number.isSafeInteger(offset) || typeof data !== 'string'
      || data.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(data)) {
      throw new ExtError('invalid_params', 'upload_chunk needs fileIndex, offset and base64 data');
    }
    // Sequential offsets only; a repeated chunk (hub retry after a lost
    // response) at an already-covered offset is a no-op, anything else
    // would corrupt assembly.
    const byteLen = Math.floor(data.replace(/=+$/, '').length * 3 / 4);
    if (offset < file.received && offset + byteLen <= file.received) return { received: file.received };
    if (offset !== file.received || offset + byteLen > file.size) {
      throw new ExtError('invalid_params', `upload_chunk offset ${offset} != received ${file.received} (size ${file.size})`);
    }
    const got = await this.pageEval(tabId,
      `(() => { const u = window.__abUpload && window.__abUpload[${JSON.stringify(params.uploadId)}];`
      + `if (!u) return -1; const f = u.files[${fileIndex}];`
      + `if (f.received !== ${offset}) return f.received;`
      + `const bin = atob(${JSON.stringify(data)}); const bytes = new Uint8Array(bin.length);`
      + `for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);`
      + `f.parts.push(bytes); f.received += bytes.length; return f.received; })()`);
    if (got !== offset + byteLen) {
      throw new ExtError('invalid_params', `upload assembly lost (page received ${got}); restart the upload`);
    }
    file.received = got;
    st.expires = Date.now() + 5 * 60_000;
    return { received: got };
  }

  async uploadCommit(site, tabId, params = {}) {
    const st = this.uploadState(site, tabId, params);
    if (st.files.some((f) => f.received !== f.size)) {
      throw new ExtError('invalid_params', 'upload_commit before all chunks arrived');
    }
    const request = this.beginRequest(site);
    try {
      // Generation captured at commit start (begin/chunk legitimately
      // span time; the assembly itself dies with its document). Assign
      // is the irreversible step, guarded like setFileInputFiles.
      const generation = this.navGeneration(tabId);
      // Same on-demand input handling as upload(): hark creates its file
      // input only after the attach button is clicked.
      const assign = async () => {
        await this.assertTabNavCurrent(site, tabId, generation, 'upload_commit');
        return this.pageEval(tabId,
        `(() => { const u = window.__abUpload && window.__abUpload[${JSON.stringify(params.uploadId)}];`
        + `if (!u) return 'lost';`
        + `const input = document.querySelector(${JSON.stringify(st.selector)});`
        + `if (!input) return 'no-input';`
        + `const dt = new DataTransfer();`
        + `for (const f of u.files) dt.items.add(new File(f.parts, f.name, { type: f.type || undefined }));`
        + `input.files = dt.files;`
        + `input.dispatchEvent(new Event('input', { bubbles: true }));`
        + `input.dispatchEvent(new Event('change', { bubbles: true }));`
        + `delete window.__abUpload[${JSON.stringify(params.uploadId)}];`
        + `return 'ok'; })()`);
      };
      let r = await assign();
      if (r === 'no-input') {
        await this.assertTabNavCurrent(site, tabId, generation, 'upload_commit');
        await this.adapter.executeScript(tabId, ATTACH_BUTTON_CLICK).catch((e) => {
          this.log(`upload 点附件按钮失败：${e.message}`);
        });
        await new Promise((res) => this.timers.setTimeout(res, 800));
        r = await assign();
      }
      if (r !== 'ok') {
        throw new ExtError('invalid_params', r === 'lost'
          ? 'upload assembly lost (page navigated?); restart the upload'
          : `selector not found: ${st.selector}`);
      }
      this.uploads.delete(params.uploadId);
      return {};
    } finally {
      this.endRequest(request);
    }
  }

  async uploadAbort(site, tabId, params = {}) {
    this.uploads.delete(params?.uploadId);
    await this.pageEval(tabId,
      `(() => { if (window.__abUpload) delete window.__abUpload[${JSON.stringify(String(params?.uploadId ?? ''))}]; return true; })()`)
      .catch(() => {});
    return {};
  }
}

const ATTACH_BUTTON_CLICK = `(() => {
  const b = document.querySelector('button[aria-label="Attach file"], button[aria-label="Add attachment"], [aria-label*="ttach"]');
  if (b) { b.click(); return true; }
  return false;
})()`;

const DOM_CLICK = `function() { /*__abDomClick*/
  const check = () => {
    if (this.disabled || (this.getAttribute && this.getAttribute('aria-disabled') === 'true')) return 'disabled';
    const r = this.getBoundingClientRect();
    const s = getComputedStyle(this);
    if (s.display === 'none' || s.visibility === 'hidden' || r.width === 0 || r.height === 0) return 'hidden';
    return 'ok';
  };
  let verdict = check();
  if (verdict !== 'ok') return verdict;
  this.scrollIntoView({ block: 'center' });
  verdict = check();
  if (verdict !== 'ok') return verdict;
  this.click();
  return 'ok';
}`;

const CLICK_PROBE = `function(x, y) {
  const r = this.getBoundingClientRect();
  const s = getComputedStyle(this);
  if (s.display === 'none' || s.visibility === 'hidden' || r.width === 0 || r.height === 0) return 'hidden';
  if (this.disabled) return 'disabled';
  // Cross-document (iframe) targets: coordinates are in the frame's
  // viewport, elementFromPoint here would misjudge; skip the probe.
  if (this.ownerDocument !== document) return 'ok';
  // Shadow DOM: probe inside the target's root, then walk the host chain
  // so a host element returned at document level is not read as covered.
  const root = this.getRootNode ? this.getRootNode() : document;
  const el = (root.elementFromPoint ? root : document).elementFromPoint(x, y);
  if (!el) return 'covered';
  let n = el;
  while (n) {
    if (n === this || this.contains(n) || (n.contains && n.contains(this))) return 'ok';
    const rn = n.getRootNode ? n.getRootNode() : null;
    n = rn && rn.host ? rn.host : null;
  }
  return 'covered';
}`;

const FILL_PROBE = `function() {
  const r = this.getBoundingClientRect();
  const s = getComputedStyle(this);
  const tag = this.tagName;
  const type = ((this.getAttribute && this.getAttribute('type')) || '').toLowerCase();
  const editable = !!this.isContentEditable || tag === 'TEXTAREA'
    || (tag === 'INPUT' && !['checkbox','radio','button','submit','reset','file','hidden','image'].includes(type));
  return {
    editable,
    readOnly: !!this.readOnly,
    disabled: !!this.disabled,
    visible: s.display !== 'none' && s.visibility !== 'hidden' && r.width > 0 && r.height > 0,
    focused: document.activeElement === this,
  };
}`;

function nodeGoneError(target) {
  return target.ref
    ? new ExtError('stale_ref', `ref ${target.ref} is stale or unknown; take a fresh snapshot`)
    : new ExtError('invalid_params', `selector not found: ${target.selector}`);
}

function isAbsolutePath(path) {
  return path.startsWith('/') || /^[A-Za-z]:[\\/]/.test(path) || path.startsWith('\\\\');
}

// Attach failure classification (protocol §6/§9): DevTools holding the tab
// is debugger_busy with a close-DevTools hint; a vanished tab is tab_gone.
export function classifyAttachFailure(e) {
  if (e instanceof ExtError) return e;
  const message = e?.message || String(e);
  if (/another debugger|already attached|devtools/i.test(message)) {
    return new ExtError('debugger_busy', `debugger busy: ${message}; 关闭 DevTools 后重试`);
  }
  if (/no tab with id|target closed/i.test(message)) {
    return new ExtError('tab_gone', message);
  }
  // Unknown attach failures (chrome:// URL, permission, ...) are not
  // DevTools contention; do not mislead with the close-DevTools hint.
  return new ExtError('internal', `debugger attach failed: ${message}`);
}

// CDP send failure classification (protocol §9): keep the raw message so
// the hub's tab_hung mapping (target closed|renderer|is busy) still fires.
export function classifyDebuggerFailure(e) {
  if (e instanceof ExtError) return e;
  const message = e?.message || String(e);
  if (/another debugger|already attached/i.test(message)) {
    return new ExtError('debugger_busy', `debugger busy: ${message}; 关闭 DevTools 后重试`);
  }
  if (/no tab with id/i.test(message)) return new ExtError('tab_gone', message);
  return new ExtError('internal', message);
}

// ---- AX outline (protocol §4.1), ported from cdp.rs ax_outline() ----

const MARKER_ORDER = ['level', 'disabled', 'checked', 'expanded', 'selected', 'pressed'];

function markersOf(node) {
  const props = new Map();
  for (const prop of node.properties || []) {
    if (prop?.name) props.set(prop.name, prop.value?.value);
  }
  const markers = [];
  for (const name of MARKER_ORDER) {
    // AXProperty values may be booleans or token strings ("expanded",
    // "pressed", "true"/"mixed" for tristate); AXNode also carries some
    // of these as top-level fields. Read both.
    let value = props.has(name) ? props.get(name) : node[name];
    if (value && typeof value === 'object') value = value.value;
    if (value === undefined) continue;
    if (name === 'level') {
      if (Number.isFinite(value)) markers.push(`[level=${value}]`);
    } else if (value === true || value === 'true' || value === name) {
      markers.push(`[${name}]`);
    } else if (value === 'mixed' && (name === 'checked' || name === 'pressed')) {
      markers.push(`[${name}=mixed]`);
    }
  }
  return markers;
}

// AX tree nodes -> outline text + ref map. Depth-first from the root (the
// node nobody lists as a child), or from the `withinBackend` subtree when
// given; ignored nodes are skipped but their children kept, refs e1.. in
// outline order, output truncated at maxItems lines.
export function axOutline(nodes, maxItems, withinBackend = null) {
  const byId = new Map();
  const isChild = new Set();
  for (const node of nodes) {
    if (node?.nodeId != null) byId.set(String(node.nodeId), node);
    for (const kid of node?.childIds || []) isChild.add(String(kid));
  }
  const lines = [];
  const refs = new Map();
  const seen = new Set();
  const walk = (id, depth) => {
    if (lines.length >= maxItems || seen.has(id)) return;
    seen.add(id);
    const node = byId.get(id);
    if (!node) return;
    const ignored = node.ignored === true;
    const role = node.role?.value || '';
    const name = node.name?.value || '';
    // Generic containers only earn a line when they carry a name; every
    // other named/unnamed role does (cdp.rs ax_outline condition).
    const show = !ignored && role && role !== 'none'
      && (role !== 'generic' || name !== '');
    let childDepth = depth;
    if (show) {
      // Page-controlled name text must not forge outline grammar: a name
      // containing [ref=e99] would otherwise be read back as a real ref
      // by the hub's ref extraction. Break the token with a space.
      const cleanName = name.replace(/"/g, "'").replace(/[\r\n]+/g, ' ')
        .replace(/\[ref=/gi, '[ref =');
      const cleanRole = String(role).replace(/[\r\n"]/g, ' ').replace(/\[ref=/gi, '[ref =');
      const markers = markersOf(node);
      const backend = node.backendDOMNodeId;
      // No backend node -> no ref printed and no ref number consumed:
      // a printed ref that resolves to nothing only stale_refs later.
      let refSuffix = '';
      if (Number.isInteger(backend) && backend > 0) {
        const ref = `e${refs.size + 1}`;
        refs.set(ref, backend);
        refSuffix = ` [ref=${ref}]`;
      }
      lines.push(`${'  '.repeat(depth)}- ${cleanRole} "${cleanName}"`
        + `${markers.length ? ` ${markers.join(' ')}` : ''}${refSuffix}`);
      childDepth = depth + 1;
    }
    for (const kid of node.childIds || []) walk(String(kid), childDepth);
  };
  if (withinBackend != null) {
    const root = nodes.find((n) => n?.backendDOMNodeId === withinBackend);
    if (root) walk(String(root.nodeId), 0);
  } else {
    for (const node of nodes) {
      if (node?.nodeId != null && !isChild.has(String(node.nodeId))) {
        walk(String(node.nodeId), 0);
      }
    }
  }
  return { outline: lines.length ? `${lines.join('\n')}\n` : '', refs };
}

// A trusted-click point must land inside the viewport; dispatching outside
// it clicks nothing (cdp.rs click_point_on_screen).
export function clickPointOnScreen(x, y, vw, vh) {
  return Number.isFinite(x) && Number.isFinite(y) && x >= 0 && y >= 0 && x < vw && y < vh;
}

// ---- press key set (protocol §4) ----

const NAMED_KEYS = {
  Enter: { code: 'Enter', vk: 13, text: '\r' },
  Escape: { code: 'Escape', vk: 27 },
  Tab: { code: 'Tab', vk: 9 },
  Backspace: { code: 'Backspace', vk: 8 },
  Delete: { code: 'Delete', vk: 46 },
  ArrowUp: { code: 'ArrowUp', vk: 38 },
  ArrowDown: { code: 'ArrowDown', vk: 40 },
  ArrowLeft: { code: 'ArrowLeft', vk: 37 },
  ArrowRight: { code: 'ArrowRight', vk: 39 },
  Home: { code: 'Home', vk: 36 },
  End: { code: 'End', vk: 35 },
  PageUp: { code: 'PageUp', vk: 33 },
  PageDown: { code: 'PageDown', vk: 34 },
};

export function keySpec(key) {
  if (typeof key === 'string' && Object.prototype.hasOwnProperty.call(NAMED_KEYS, key)) {
    return { key, ...NAMED_KEYS[key] };
  }
  if (key === 'Shift+Tab') {
    return { key: 'Tab', code: 'Tab', vk: 9, modifiers: 8 }; // Shift modifier bit
  }
  if (typeof key === 'string' && /^[a-z]$/.test(key)) {
    const upper = key.toUpperCase();
    return { key, code: `Key${upper}`, vk: upper.charCodeAt(0), text: key };
  }
  if (typeof key === 'string' && /^[0-9]$/.test(key)) {
    return { key, code: `Digit${key}`, vk: key.charCodeAt(0), text: key };
  }
  throw new ExtError('invalid_params', `unsupported key: ${String(key).slice(0, 32)}`);
}
