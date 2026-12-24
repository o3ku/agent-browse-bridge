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

import { ExtError, siteForUrl } from './protocol.js';

export const DEFAULT_IDLE_DETACH_MS = 8_000; // protocol §6: 5-10 s, hub policy overrides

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
    this.timers = opts.timers || { setTimeout: (...a) => globalThis.setTimeout(...a), clearTimeout: (id) => globalThis.clearTimeout(id) };
    this.idleDetachMs = DEFAULT_IDLE_DETACH_MS;
    this.sessions = new Map(); // site -> session (attached or attaching)
    this.detaching = new Map(); // tabId -> in-flight self-initiated detach
    this.uploads = new Map(); // uploadId -> cross-machine upload state (§4)
    this.uploadSeq = 0;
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
  beginRequest(site) {
    const session = site ? this.sessions.get(site) : null;
    if (!session) return;
    session.inFlight += 1;
    this.clearIdle(session);
  }

  endRequest(site) {
    const session = site ? this.sessions.get(site) : null;
    if (!session) return;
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
    session.idleTimer = this.timers.setTimeout(() => {
      session.idleTimer = null;
      this.detachSession(session, 'idle_detach').catch((e) => this.log(`debugger detach 失败：${e.message}`));
    }, this.idleDetachMs);
  }

  // Attach (or reuse) the debugger session for a claimed tab. Reuse across
  // one send flow (snapshot->click->fill) is the point of idle detach: the
  // infobar must not flash per operation.
  async ensureAttached(site, tabId) {
    // A self-initiated detach for this tab may still be in flight (idle
    // detach immediately followed by a new request): wait it out so the
    // detach's onDetach cannot be mistaken for an external detach of the
    // new session, and Chrome never sees attach racing detach.
    const pendingDetach = this.detaching.get(tabId);
    if (pendingDetach) await pendingDetach.catch(() => {});
    const existing = this.sessions.get(site);
    if (existing && existing.tabId === tabId) {
      if (existing.attaching) await existing.attaching;
      if (existing.attached) return existing;
    }
    if (existing) await this.detachSession(existing, 'release');
    const session = {
      site,
      tabId,
      attached: false,
      attaching: null,
      refs: new Map(), // ref -> backendDOMNodeId, this attach only (§6)
      inFlight: 0,
      idleTimer: null,
    };
    this.sessions.set(site, session);
    session.attaching = (async () => {
      try {
        await this.adapter.debuggerAttach(tabId);
      } catch (e) {
        if (this.sessions.get(site) === session) this.sessions.delete(site);
        throw classifyAttachFailure(e);
      }
      session.attached = true;
      // DOM/Accessibility domains must be enabled before node ids and the
      // AX tree are reliable; Page for layout metrics (click viewport).
      try {
        for (const method of ['DOM.enable', 'Accessibility.enable', 'Page.enable']) {
          await this.send(session, method, {});
        }
      } catch (e) {
        // Do not leak a half-enabled attach with no idle timer or event.
        if (this.sessions.get(site) === session) this.sessions.delete(site);
        session.attached = false;
        await this.adapter.debuggerDetach(tabId).catch(() => {});
        throw classifyDebuggerFailure(e);
      }
      this.sendEvent('attach', { site, attached: true });
    })();
    try {
      await session.attaching;
    } finally {
      session.attaching = null;
    }
    // No idle timer here: the caller's endRequest arms it, so a first
    // attach cannot idle-detach while its own request is still running
    // (beginRequest ran before the session existed).
    return session;
  }

  async send(session, method, params) {
    return this.adapter.debuggerSend(session.tabId, method, params);
  }

  // Single detach path: clear state first (refs die with the attach, §6),
  // then detach best-effort and emit the attach event with the reason.
  // The in-flight detach is registered in this.detaching before calling
  // Chrome: our own detach also fires onDetach, and onExternalDetach must
  // recognize (and swallow) that echo instead of killing a newer session
  // on the same tab. ensureAttached waits on the same registry entry.
  async detachSession(session, reason) {
    if (session.detaching) return session.detaching;
    const work = (async () => {
      // Attach IPC still in flight (release/dropClaim racing attach):
      // wait for it, or the completed attach leaks with no idle timer.
      if (session.attaching) await session.attaching.catch(() => {});
      const wasCurrent = this.sessions.get(session.site) === session;
      if (wasCurrent) this.sessions.delete(session.site);
      this.clearIdle(session);
      session.refs.clear();
      const wasAttached = session.attached;
      session.attached = false;
      if (!wasAttached) return;
      try {
        await this.adapter.debuggerDetach(session.tabId);
      } catch {
        // Already detached (DevTools took over, tab closed): state is
        // clear either way, and the event below is what the hub needs.
      }
      if (wasCurrent) {
        this.sendEvent('attach', { site: session.site, attached: false, reason });
      }
    })();
    session.detaching = work;
    this.detaching.set(session.tabId, work);
    try {
      await work;
    } finally {
      if (this.detaching.get(session.tabId) === work) this.detaching.delete(session.tabId);
      session.detaching = null;
    }
  }

  // SW restart reconciliation (protocol §6): sessions are in-memory but a
  // Chrome-side attach survives SW recycling. On startup, detach any
  // muse/hark target still attached; the next request re-attaches on
  // demand. Simpler and safer than guessing Chrome's repeat-attach
  // semantics (a blind re-attach could misreport debugger_busy).
  async reconcile() {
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
      // Register in detaching so a request arriving mid-reconcile waits
      // instead of attaching into the path of this detach.
      const work = this.adapter.debuggerDetach(target.tabId).catch(() => {});
      this.detaching.set(target.tabId, work);
      try {
        await work;
      } finally {
        if (this.detaching.get(target.tabId) === work) this.detaching.delete(target.tabId);
      }
    }
  }

  async detachSite(site, reason = 'release') {
    const session = this.sessions.get(site);
    if (session) await this.detachSession(session, reason);
  }

  // chrome.debugger.onDetach from the background glue. Our own detach
  // calls land here too; the detaching registry swallows those echoes
  // (detachSession emits the event itself), so a newer session on the
  // same tab is never mistaken for externally detached.
  onExternalDetach(tabId, chromeReason) {
    if (this.detaching.has(tabId)) return;
    for (const session of [...this.sessions.values()]) {
      if (session.tabId !== tabId) continue;
      const reason = EXTERNAL_DETACH_REASONS[chromeReason] || 'canceled_by_user';
      this.sessions.delete(session.site);
      this.clearIdle(session);
      session.refs.clear();
      session.attached = false;
      this.sendEvent('attach', { site: session.site, attached: false, reason });
    }
  }

  // Navigation kills refs even though the attach survives (protocol §6).
  invalidateRefs(tabId) {
    for (const session of this.sessions.values()) {
      if (session.tabId === tabId) session.refs.clear();
    }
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
    this.beginRequest(site);
    try {
      const session = await this.ensureAttached(site, tabId);
      const withinBackend = within ? await this.selectorBackend(session, within) : null;
      let tree;
      try {
        tree = await this.send(session, 'Accessibility.getFullAXTree', {});
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      const { outline, refs } = axOutline(tree?.nodes || [], maxItems, withinBackend);
      session.refs = refs;
      return { outline };
    } finally {
      this.endRequest(site);
    }
  }

  // ---- click (protocol §4: trusted for ref and selector alike) ----

  async click(site, tabId, params = {}) {
    const target = this.targetOf(params);
    this.beginRequest(site);
    try {
      const { session, backend } = await this.resolveTarget(site, tabId, target);
      return await this.clickBackend(session, backend, target);
    } finally {
      this.endRequest(site);
    }
  }

  async clickBackend(session, backend, target) {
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
      return this.domClick(session, backend); // CDP failure: DOM fallback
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
      return this.domClick(session, backend);
    }
    if (!clickPointOnScreen(x, y, viewport.w, viewport.h)) {
      throw new ExtError('not_actionable', `element is hidden (click point ${Math.round(x)},${Math.round(y)} outside viewport ${viewport.w}x${viewport.h})`);
    }

    let probe;
    try {
      probe = await this.callOnNode(session, backend, CLICK_PROBE, [x, y]);
    } catch {
      return this.domClick(session, backend);
    }
    if (probe === 'hidden') throw new ExtError('not_actionable', 'element is hidden (not visible)');
    if (probe === 'disabled') throw new ExtError('not_actionable', 'element is covered by its disabled state');
    if (probe !== 'ok') throw new ExtError('not_actionable', 'element is covered by another element at the click point');

    // Trusted click. DOM fallback only if nothing was pressed yet: a
    // fallback after mousePressed could double-click.
    let pressed = false;
    try {
      await this.send(session, 'Input.dispatchMouseEvent', { type: 'mouseMoved', x, y, button: 'none' });
      await this.send(session, 'Input.dispatchMouseEvent', { type: 'mousePressed', x, y, button: 'left', clickCount: 1 });
      pressed = true;
      await this.send(session, 'Input.dispatchMouseEvent', { type: 'mouseReleased', x, y, button: 'left', clickCount: 1 });
    } catch (e) {
      if (!pressed) return this.domClick(session, backend);
      throw classifyDebuggerFailure(e);
    }
    return {}; // via is only present for the DOM fallback (protocol §4)
  }

  async domClick(session, backend) {
    try {
      await this.callOnNode(session, backend,
        'function() { this.scrollIntoView({block:"center"}); this.click(); return true; }');
    } catch (e) {
      throw classifyDebuggerFailure(e);
    }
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
    this.beginRequest(site);
    try {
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
      await this.dispatchKey(session, spec);
      return {};
    } finally {
      this.endRequest(site);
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
    this.beginRequest(site);
    try {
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
        // force replaces existing content (relay/old-driver semantics):
        // select all + Backspace before inserting, or a retry after a
        // failed fill would send old text + new text together.
        try {
          await this.callOnNode(session, backend,
            'function() { if (this.select) this.select(); else document.execCommand("selectAll", false, null); return true; }');
        } catch (e) {
          throw classifyDebuggerFailure(e);
        }
        await this.dispatchKey(session, keySpec('Backspace'));
      }
      try {
        // Multi-line values go in verbatim (protocol §4).
        await this.send(session, 'Input.insertText', { text: value });
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      if (submit) {
        // Enter on the focused element: keyDown carries text "\r" (§4).
        await this.dispatchKey(session, keySpec('Enter'));
      }
      return {};
    } finally {
      this.endRequest(site);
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
    this.beginRequest(site);
    try {
      const session = await this.ensureAttached(site, tabId);
      let nodeId = await this.querySelector(session, selector);
      if (!nodeId) {
        // hark creates its file input on demand: click the attach button
        // (MAIN world eval, no extra attach) and look again, mirroring
        // the old CDP driver. Hub callers never pre-click.
        await this.adapter.executeScript(tabId, ATTACH_BUTTON_CLICK).catch((e) => {
          this.log(`upload 点附件按钮失败：${e.message}`);
        });
        await new Promise((r) => this.timers.setTimeout(r, 800));
        nodeId = await this.querySelector(session, selector);
      }
      if (!nodeId) throw new ExtError('invalid_params', `selector not found: ${selector}`);
      try {
        // The browser process reads the local paths directly; file content
        // never crosses the extension or the WebSocket (protocol §4).
        await this.send(session, 'DOM.setFileInputFiles', { files, nodeId });
      } catch (e) {
        throw classifyDebuggerFailure(e);
      }
      return {};
    } finally {
      this.endRequest(site);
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
    const uploadId = `u${++this.uploadSeq}`;
    const meta = files.map((f) => ({
      name: f.name, size: f.size,
      type: typeof f.type === 'string' && f.type.length <= 128 ? f.type : '',
    }));
    try {
      await this.pageEval(tabId,
        `(() => { window.__abUpload = window.__abUpload || {};`
        + `window.__abUpload[${JSON.stringify(uploadId)}] = { files: ${JSON.stringify(meta)}.map((m) => ({ ...m, parts: [], received: 0 })) };`
        + `return true; })()`);
    } catch (e) {
      // Begin failed after the page entry may already exist (lost response):
      // abort the assembly locally so nothing accumulates ownerless (§4).
      await this.pageEval(tabId,
        `(() => { if (window.__abUpload) delete window.__abUpload[${JSON.stringify(uploadId)}]; return true; })()`)
        .catch(() => {});
      throw e;
    }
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
    this.beginRequest(site);
    try {
      // Same on-demand input handling as upload(): hark creates its file
      // input only after the attach button is clicked.
      const assign = () => this.pageEval(tabId,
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
      let r = await assign();
      if (r === 'no-input') {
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
      this.endRequest(site);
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
      const ref = `e${lines.length + 1}`;
      const cleanName = name.replace(/"/g, "'").replace(/[\r\n]+/g, ' ');
      const markers = markersOf(node);
      lines.push(`${'  '.repeat(depth)}- ${role} "${cleanName}"`
        + `${markers.length ? ` ${markers.join(' ')}` : ''} [ref=${ref}]`);
      const backend = node.backendDOMNodeId;
      if (Number.isInteger(backend) && backend > 0) refs.set(ref, backend);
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
