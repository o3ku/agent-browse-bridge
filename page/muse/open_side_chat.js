(() => {
      const { base, index, mode } = {{=nameParts_task_name}};
      // Row name: the [title] attribute, else the row's own text (right after a reload the attribute can lag behind
      // the text on some muse builds, which made every never-opened side chat "not found").
      const title = (r) => { const t = r.querySelector('[title]'); const a = t ? (t.getAttribute('title') || '').trim() : ''; if (a) return a; return (r.textContent || '').replace(/\s+/g, ' ').trim(); };
      const rows = [...document.querySelectorAll('[data-testid="hatch-thread-row"]')].filter((r) => title(r) === base);
      const r = rows[index] || rows[0];
      const activeRow = document.querySelector('[data-testid="hatch-thread-row"][aria-current="page"], [data-testid="hatch-thread-row"][aria-selected="true"]');
      const active = activeRow ? title(activeRow) : '';
      if (!r) return JSON.stringify({ status: 'none', active });
      r.scrollIntoView({ block: 'nearest' }); const b = r.getBoundingClientRect();
      const link = r.querySelector('a[href*="/thread/"]');
      const href = link ? link.href : '';
      // Diagnostics for the hub log (no message content): row geometry + what actually sits at the click point.
      const diag = (x, y) => { const el = document.elementFromPoint(x, y); return { rect: [Math.round(b.left), Math.round(b.top), Math.round(b.width), Math.round(b.height)], hit: el ? el.tagName.toLowerCase() + (el.getAttribute('role') ? `[role=${el.getAttribute('role')}]` : '') + (r.contains(el) ? '' : ' (outside row)') : 'none', active, href: href ? 'thread-link' : '' }; };
      const fire = (target, x, y) => {
        const o = { bubbles: true, cancelable: true, clientX: x, clientY: y, button: 0, buttons: 1, pointerId: 1, pointerType: 'mouse', isPrimary: true };
        target.dispatchEvent(new PointerEvent('pointerdown', o)); target.dispatchEvent(new MouseEvent('mousedown', o));
        const u = { ...o, buttons: 0 }; target.dispatchEvent(new PointerEvent('pointerup', u)); target.dispatchEvent(new MouseEvent('mouseup', u)); target.dispatchEvent(new MouseEvent('click', u));
      };
      if (mode === 'mark') {
        // Tag the exact row so the hub can trusted-click it by selector
        // (snapshot refs pointed at the wrong element live, and synthetic
        // clicks are ignored: isTrusted=false).
        document.querySelectorAll('[data-agent-bridge-open]').forEach((e) => e.removeAttribute('data-agent-bridge-open'));
        r.setAttribute('data-agent-bridge-open', '1');
        return JSON.stringify({ status: 'marked', ...diag(b.left + b.width / 2, b.top + b.height / 2), href });
      }
      if (mode === 'probe') { const x = b.left + b.width / 2, y = b.top + b.height / 2; return JSON.stringify({ status: 'probe', ...diag(x, y) }); }
      if (mode === 'child') {
        // Last resort: a real /thread/ href beats any click; otherwise click the row's clickable child at the
        // row centre (the handler may live on the inner button/link, not the row, and top+2 can hit a hover layer).
        if (href) return JSON.stringify({ status: 'href', ...diag(b.left + b.width / 2, b.top + b.height / 2), href });
        const child = r.querySelector('a[href], button, [role="button"], [title]') || r;
        const cb = child.getBoundingClientRect();
        const x = cb.width ? cb.left + cb.width / 2 : b.left + b.width / 2;
        const y = cb.height ? cb.top + cb.height / 2 : b.top + b.height / 2;
        fire(document.elementFromPoint(x, y) || child, x, y);
        return JSON.stringify({ status: 'ok', ...diag(x, y) });
      }
      // Default (attempt 1): the original synthetic click on the row itself.
      const x = b.left + 30, y = b.top + 2;
      fire(r, x, y);
      return JSON.stringify({ status: 'ok', ...diag(x, y) });
    })()
