(() => {
      const panel = document.querySelector('[data-testid="hatch-side-chats-panel-content"]') || document;
      // Muse rows are not <a> links (verified live): identity may hide in
      // data-*/aria attributes on the row or its children/ancestors.
      // Scan attribute values for a /thread/<id> or a bare uuid so the
      // list carries id whenever the DOM exposes it at all.
      const idOf = (r) => {
        const els = [r, ...r.querySelectorAll('*')];
        for (let e = r.parentElement, i = 0; e && i < 3; e = e.parentElement, i++) els.push(e);
        for (const el of els) {
          for (const a of el.attributes || []) {
            const m = String(a.value || '').match(/\/thread\/([\w-]+)/);
            if (m) return m[1];
          }
        }
        for (const el of els) {
          for (const a of el.attributes || []) {
            if (!/id|thread|chat/i.test(a.name)) continue;
            const m = String(a.value || '').match(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i);
            if (m) return m[0];
          }
        }
        return '';
      };
      const rows = [...panel.querySelectorAll('[data-testid="hatch-thread-row"]')].map(r => {
        const anchor = r.querySelector('a[href*="/thread/"]') || r.closest('a[href*="/thread/"]');
        const id = idOf(r);
        return {
          title: (r.querySelector('[title]')?.getAttribute('title') || '').trim(),
          active: r.getAttribute('aria-current') === 'page',
          href: anchor?.href || (id ? location.origin + '/thread/' + id : '')
        };
      });
      const empty = [...panel.querySelectorAll('[data-slot="null-state"] h3, [data-slot="null-state"] [role="heading"]')]
        .some(h => h.textContent.trim() === 'Start a side chat');
      const filtered = !!panel.querySelector('input[type="search"]')?.value.trim();
      return JSON.stringify({ url: location.href, rows, empty, filtered });
    })()
