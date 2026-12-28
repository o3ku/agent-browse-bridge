(async () => {
  // hark pure-API adapter (page-internal fetch, same-origin credentials).
  // No DOM reading: every op is a REST call observed in the 2026-12-25
  // probe logs. Failures return {error, status} and the hub surfaces
  // them verbatim — there is no DOM fallback by design (April).
  const req = {{=req}};
  const tz = () => { try { return Intl.DateTimeFormat().resolvedOptions().timeZone || 'Asia/Shanghai'; } catch { return 'Asia/Shanghai'; } };
  const call = async (method, path, body) => {
    const res = await fetch(path, {
      method,
      credentials: 'include',
      headers: body ? { 'content-type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let json = null;
    try { json = text ? JSON.parse(text) : null; } catch { /* non-JSON error page */ }
    if (!res.ok) {
      const msg = (json && (json.error || json.message)) || text.slice(0, 200) || res.statusText;
      throw Object.assign(new Error(`hark api ${method} ${path.split('?')[0]} -> ${res.status}: ${msg}`), { status: res.status });
    }
    return json;
  };
  const userId = async () => {
    if (window.__abHarkUserId) return window.__abHarkUserId;
    const s = await call('GET', '/api/auth/get-session');
    const id = s && s.user && s.user.id;
    if (!id) throw new Error('hark api: not logged in (get-session has no user)');
    window.__abHarkUserId = id;
    return id;
  };
  const textOf = (content) => {
    if (typeof content === 'string') return content;
    if (Array.isArray(content)) return content.map((p) => (typeof p === 'string' ? p : (p && (p.text || p.content)) || '')).filter(Boolean).join('\n');
    if (content && typeof content === 'object') return content.text || content.markdown || '';
    return '';
  };
  const attachmentsOf = (m) => {
    const raw = m.attachments || m.files || (m.metadata && m.metadata.attachments) || [];
    if (!Array.isArray(raw)) return [];
    return raw.map((a) => ({
      name: a.name || a.filename || 'attachment',
      // Real history objects (2026-12-26 live): { id, name, mediaType, size, s3Key, path, downloadUrl } — camelCase,
      // downloadUrl relative to hark.com. Older/probe shapes stay accepted.
      kind: /^image\//.test(a.mediaType || a.media_type || a.content_type || '') || a.kind === 'image' ? 'image' : 'file',
      href: a.downloadUrl || a.download_url || a.preview_url || a.url || null,
      thumb: null,
    }));
  };
  try {
    switch (req.op) {
      case 'ping': {
        const s = await call('GET', '/api/conversations/status');
        return JSON.stringify({ ok: true, url: location.href, statuses: s.statuses || {}, unread: s.unread || [] });
      }
      case 'list': {
        const [list, main] = await Promise.all([
          call('GET', '/api/conversations'),
          call('GET', `/api/conversations/main?timezone=${encodeURIComponent(tz())}`).catch(() => null),
        ]);
        return JSON.stringify({
          conversations: list.conversations || [],
          mainId: (main && (main.conversationId || main.id)) || null,
        });
      }
      case 'create': {
        const r = await call('POST', '/api/conversations', { title: req.title || 'New chat', timezone: tz(), autoTitle: true });
        return JSON.stringify({ conversationId: r.conversationId });
      }
      case 'rename':
        await call('PATCH', `/api/conversations/${encodeURIComponent(req.id)}`, { title: req.title });
        return JSON.stringify({ ok: true });
      case 'delete':
        await call('DELETE', `/api/conversations/${encodeURIComponent(req.id)}`);
        return JSON.stringify({ ok: true });
      case 'archive':
        await call('POST', `/api/conversations/${encodeURIComponent(req.id)}/archive`, {});
        return JSON.stringify({ ok: true });
      case 'status': {
        const s = await call('GET', '/api/conversations/status');
        return JSON.stringify({ statuses: s.statuses || {}, unread: s.unread || [] });
      }
      case 'history': {
        const q = new URLSearchParams({ conversationId: req.id, v: '2' });
        if (req.before) { q.set('before', req.before); if (req.beforeCreatedAt) q.set('beforeCreatedAt', String(req.beforeCreatedAt)); }
        const h = await call('GET', `/api/messages/history?${q}`);
        const messages = [];
        const log = Array.isArray(h.log) ? h.log : [];
        const byId = h.messages || {};
        for (const entry of log) {
          const m = byId[entry.id];
          if (!m) continue;
          const role = m.role === 'user' ? 'user' : 'assistant';
          const text = textOf(m.content);
          const atts = attachmentsOf(m);
          if (!text && !atts.length && entry.kind !== 'ask' && entry.kind !== 'window') continue;
          messages.push({
            id: m.id || entry.id, role, text,
            ts: typeof m.timestamp === 'number' ? m.timestamp : (m.createdAtMs || null),
            attachments: atts,
            kind: entry.kind === 'ask' || entry.kind === 'window' ? 'card' : '',
            approval: null,
          });
        }
        // Fallback shape: messages as a plain array.
        if (!log.length && Array.isArray(h.messages)) {
          for (const m of h.messages) {
            messages.push({ id: m.id, role: m.role === 'user' ? 'user' : 'assistant', text: textOf(m.content), ts: m.timestamp || m.createdAtMs || null, attachments: attachmentsOf(m), kind: '', approval: null });
          }
        }
        return JSON.stringify({
          messages,
          hasMore: !!(h.hasMore || (h.older && h.older.hasMore)),
          cursor: (h.older && h.older.cursor) || h.nextCursor || null,
        });
      }
      case 'send': {
        const body = {
          timezone: tz(),
          conversationId: req.id,
          message: req.message || '',
          // Hub-generated stable keys (P0-5): one per logical message,
          // reused across any hub-side retry of the same request, so a
          // resend after an unknown outcome dedupes server-side instead
          // of double-posting. Fallback only for an older hub.
          idempotencyKey: req.idempotencyKey || crypto.randomUUID(),
          responseMessageId: req.responseMessageId || crypto.randomUUID(),
          expectedUserId: await userId(),
        };
        if (req.attachments && req.attachments.length) body.attachments = req.attachments;
        const r = await call('POST', `/api/messages/send?cid=${encodeURIComponent(req.id)}`, body);
        return JSON.stringify({ ok: true, messageId: r.messageId, conversationId: r.conversationId, idempotencyKey: body.idempotencyKey });
      }
      case 'upload': {
        // Bytes were staged into window.__abHarkUpload[req.key] as base64
        // chunks by the hub (eval size limits); assemble the Blob here.
        const store = window.__abHarkUpload || {};
        const parts = store[req.key];
        if (!parts) throw new Error('hark api upload: staged bytes missing (page reloaded?)');
        delete store[req.key];
        const bin = atob(parts.join(''));
        const bytes = new Uint8Array(bin.length);
        for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
        const presign = await call('POST', `/api/files/upload/${encodeURIComponent(req.id)}/presign`, {
          filename: req.name, content_type: req.contentType, size: bytes.length,
        });
        const put = await fetch(presign.upload_url, {
          method: 'PUT',
          headers: { 'content-type': presign.content_type || req.contentType },
          body: new Blob([bytes], { type: presign.content_type || req.contentType }),
        });
        if (!put.ok) throw new Error(`hark api upload: S3 PUT -> ${put.status}`);
        const fin = await call('POST', `/api/files/${encodeURIComponent(req.id)}/${encodeURIComponent(presign.attachment_id)}/finalize`, {
          s3_key: presign.s3_key, path: presign.path,
        });
        return JSON.stringify({
          attachment: {
            attachment_id: fin.attachment_id, name: fin.name || req.name,
            media_type: fin.media_type || req.contentType, size: fin.size || bytes.length,
            path: fin.path, s3_key: fin.s3_key,
            kind: /^image\//.test(fin.media_type || req.contentType) ? 'image' : 'file',
          },
        });
      }
      case 'download': {
        const res = await fetch(req.href, { credentials: 'include' });
        if (!res.ok) throw new Error(`hark api download -> ${res.status}`);
        const buf = new Uint8Array(await res.arrayBuffer());
        if (buf.length > 64 * 1024 * 1024) throw new Error('hark api download: over 64 MiB');
        window.__abHarkDownload = buf;
        return JSON.stringify({ ok: true, size: buf.length, mime: res.headers.get('content-type') || '' });
      }
      case 'download_chunk': {
        const buf = window.__abHarkDownload;
        if (!buf) throw new Error('hark api download: buffer missing');
        const slice = buf.subarray(req.offset, req.offset + 256 * 1024);
        let bin = '';
        for (let i = 0; i < slice.length; i += 8192) bin += String.fromCharCode.apply(null, slice.subarray(i, i + 8192));
        const done = req.offset + slice.length >= buf.length;
        if (done) delete window.__abHarkDownload;
        return JSON.stringify({ b64: btoa(bin), done });
      }
      default:
        throw new Error(`hark api: unknown op ${req.op}`);
    }
  } catch (e) {
    // Write outcome (P0-5): a network failure / 408 / 5xx after the
    // request was issued may mean the server committed it — unknown,
    // never auto-resend. An answered 4xx is a rejection.
    const status = (e && e.status) || 0;
    const write = ['send', 'create', 'rename', 'delete', 'archive', 'upload'].includes(req.op);
    const outcome = write && (!status || status === 408 || status >= 500) ? 'unknown' : 'rejected';
    return JSON.stringify({ error: String(e && e.message || e), status, outcome });
  }
})()
