(async () => {
  // muse borrowed-page-connection adapter (2026-12-25 probe phase 4).
  // Read path only: sessions.list / chat.history via the page's own
  // gateway snapshot sendRequest, activity from __hatch_store__, events
  // via onEvent. The send method was NOT observed in April's logs
  // (chat.stream is BotArk-documented but unmeasured here), so `send`
  // errors explicitly instead of guessing params at a real account;
  // hub send/create/rename/archive/delete/decide stay on the DOM path
  // until the probe records them. No DOM fallback for reads: a shape we
  // do not recognise errors with its top-level keys, never empty-ok.
  const req = {{=req}};
  const snapshot = () => {
    const g = window.__hatchEarlyGatewayRuntimeState;
    const rt = g && g.activeRuntime;
    if (!rt || typeof rt.getSnapshot !== 'function') {
      throw new Error('muse api: gateway runtime not found (__hatchEarlyGatewayRuntimeState.activeRuntime missing; page not loaded/logged in?)');
    }
    const snap = rt.getSnapshot();
    if (!snap || typeof snap.sendRequest !== 'function') {
      throw new Error('muse api: gateway snapshot has no sendRequest');
    }
    return snap;
  };
  const store = () => {
    const s = window.__hatch_store__;
    return s && typeof s.getState === 'function' ? s.getState() : null;
  };
  // Event tap: subscribe once per page, keep a small ring + last delta
  // per session so signature/activity reflect pushes, not just polls.
  const tapEvents = (snap) => {
    if (window.__abMuseTap || typeof snap.onEvent !== 'function') return;
    window.__abMuseTap = { ring: [], lastDelta: {}, sessionsAt: 0, approvalsAt: 0, activityAt: 0 };
    const tap = window.__abMuseTap;
    const on = (name, fn) => { try { snap.onEvent(name, fn); } catch { /* event name may not exist */ } };
    on('delta.presentation', (p) => {
      const sid = p && (p.session_id || (p.chat_context && p.chat_context.chat_id));
      if (sid) tap.lastDelta[sid] = { seq: p.seq || 0, id: p.message_id || p.id || '', at: Date.now() };
      tap.ring.push({ name: 'delta.presentation', at: Date.now() });
      if (tap.ring.length > 50) tap.ring.shift();
    });
    on('sessions.updated', () => { tap.sessionsAt = Date.now(); });
    on('approvals.snapshot', () => { tap.approvalsAt = Date.now(); });
    on('activity.updated', () => { tap.activityAt = Date.now(); });
  };
  const call = async (name, params) => {
    const snap = snapshot();
    tapEvents(snap);
    // expectedGatewayTargetKey: the page passes it; mirror when known.
    const opts = {};
    const g = window.__hatchEarlyGatewayRuntimeState;
    if (g && g.activeTargetKey) opts.expectedGatewayTargetKey = g.activeTargetKey;
    return snap.sendRequest(name, params, opts);
  };
  const topKeys = (v) => (v && typeof v === 'object' ? Object.keys(v).slice(0, 20).join(',') : typeof v);
  const findArray = (v, keys) => {
    if (Array.isArray(v)) return v;
    if (!v || typeof v !== 'object') return null;
    for (const k of keys) if (Array.isArray(v[k])) return v[k];
    for (const k of Object.keys(v)) {
      const inner = v[k];
      if (inner && typeof inner === 'object' && !Array.isArray(inner)) {
        for (const k2 of keys) if (Array.isArray(inner[k2])) return inner[k2];
      }
    }
    return null;
  };
  const str = (...vals) => {
    for (const v of vals) if (typeof v === 'string' && v) return v;
    return '';
  };
  const activityOf = () => {
    const st = store() || {};
    const chat = st.chat || {};
    const act = st.activity || {};
    const pending = act.snapshotPendingApprovalsById && typeof act.snapshotPendingApprovalsById === 'object'
      ? Object.keys(act.snapshotPendingApprovalsById).length : 0;
    const busy = !!(chat.isStreaming || chat.isExpectingBotResponse || (st.composer && st.composer.pendingSend));
    return {
      busy,
      text: str(act.agentActivityText, act.agentActivityCode),
      awaiting: pending > 0 ? 'approval' : '',
      pendingApprovals: pending,
      currentSessionId: str(act.currentChatSessionId),
      currentRouteKey: str(act.currentChatRouteKey),
    };
  };
  const sigOf = () => {
    const st = store() || {};
    const chat = st.chat || {};
    const ids = Array.isArray(chat.messageIds) ? chat.messageIds : [];
    const tap = window.__abMuseTap;
    const deltas = tap ? Object.values(tap.lastDelta).map((d) => `${d.id}:${d.seq}`).join(',') : '';
    return `${ids.length}|${ids[ids.length - 1] || ''}|${chat.isStreaming ? 1 : 0}|${deltas}`;
  };
  try {
    switch (req.op) {
      case 'ping': {
        const snap = snapshot();
        tapEvents(snap);
        return JSON.stringify({
          ok: true,
          connected: snap.isConnected !== false,
          connectionState: str(snap.connectionState),
          hasStore: !!store(),
        });
      }
      case 'list': {
        // view enum value unobserved (string(8)); omit rather than guess.
        const r = await call('sessions.list', { include_peer_sidechats: true });
        const arr = findArray(r, ['sessions', 'items', 'chats', 'threads', 'data', 'results']);
        if (!arr) throw new Error(`muse api: sessions.list shape unrecognised (top keys: ${topKeys(r)}); probe result skeleton needed`);
        const sessions = [];
        for (const s of arr) {
          if (!s || typeof s !== 'object') continue;
          const id = str(s.id, s.session_id, s.chat_id, s.thread_id, s.root_agent_id);
          if (!id) continue;
          sessions.push({
            id,
            title: str(s.title, s.name, s.display_name, s.thread_title),
            kind: str(s.kind, s.chat_kind, s.type),
            updatedAtMs: s.updated_at_ms || s.last_activity_at_ms || s.activity_at_ms || s.updatedAtMs || null,
            archived: !!(s.archived || s.archived_at_ms || s.archivedAt),
          });
        }
        if (!sessions.length && arr.length) {
          throw new Error(`muse api: sessions.list entries have no id field (entry keys: ${topKeys(arr[0])})`);
        }
        return JSON.stringify({ sessions });
      }
      case 'history': {
        const params = { limit: req.limit || 200 };
        if (req.sessionId) params.session_id = req.sessionId;
        // transcript_mode enum unobserved (string(8)); omit rather than guess.
        const r = await call('chat.history', params);
        const arr = findArray(r, ['messages', 'items', 'events', 'chat_events', 'history', 'data']);
        if (!arr) throw new Error(`muse api: chat.history shape unrecognised (top keys: ${topKeys(r)}); probe result skeleton needed`);
        const messages = [];
        for (const m of arr) {
          if (!m || typeof m !== 'object') continue;
          const payload = m.payload && typeof m.payload === 'object' ? m.payload : {};
          const roleRaw = str(m.role, m.author, payload.role);
          const role = /user|human/i.test(roleRaw) ? 'user' : 'assistant';
          const text = str(m.display_text, m.fallback_text, m.text, payload.display_text, payload.text,
            typeof m.content === 'string' ? m.content : '');
          const kind = str(m.kind, m.event_name, m.type);
          if (!text && !/presentation|widget|card/i.test(kind)) continue;
          const images = (m.data && Array.isArray(m.data.images)) ? m.data.images : [];
          messages.push({
            id: str(m.message_id, m.id),
            role,
            text,
            kind: /widget|presentation/i.test(kind) ? 'widget' : '',
            ts: m.occurred_at_ms || m.created_at_ms || m.timestamp_ms || m.ts_ms || null,
            attachments: images.map((im) => ({
              name: str(im.label, im.path, 'image'),
              kind: 'image',
              href: str(im.image_url, im.url) || null,
              thumb: null,
            })),
          });
        }
        const hasMore = !!(r && (r.has_more || r.hasMore || r.has_older));
        return JSON.stringify({ messages, hasMore });
      }
      case 'activity':
        tapEvents(snapshot());
        return JSON.stringify(activityOf());
      case 'probe': {
        tapEvents(snapshot());
        const st = store() || {};
        const titles = (st.chat && st.chat.threadTitlesBySession) || {};
        return JSON.stringify({
          url: location.href,
          activity: activityOf(),
          sig: sigOf(),
          titles,
        });
      }
      case 'send':
        throw new Error('muse api: send method not yet confirmed by probe (chat.stream unmeasured); hub DOM send remains the path — send one message in the page with the probe on to record it');
      default:
        throw new Error(`muse api: unknown op ${req.op}`);
    }
  } catch (e) {
    return JSON.stringify({ error: String(e && e.message || e) });
  }
})()
