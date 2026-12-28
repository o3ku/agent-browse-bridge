#!/usr/bin/env node
// Console/extension basic-flow contract regressions (April 2026-12-24:
// "基础功能 bug 太多"). Static checks for the exact failure shapes that
// shipped: dead revoke button, auto-pairing, stale version literal,
// delete-site, top tab bar, settings writing port 0. Behavioural flows
// live in extension/test/mock-hub.mjs and the Rust tests; this file pins
// the wiring those cannot see.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const read = (p) => readFileSync(join(root, p), 'utf8');
// Windows checkout may be CRLF; extraction regexes assume LF.
const html = read('public/index.html').replace(/\r\n/g, '\n');
const conn = read('extension/src/connection.js');
const bg = read('extension/src/background.js');
const opts = read('extension/options.js');
const proto = read('extension/src/protocol.js');
const manifest = JSON.parse(read('extension/manifest.json'));
const web = read('rs/hub/src/web.rs');
const sess = read('rs/hub/src/session.rs');
const hubRs = read('rs/hub/src/hub.rs');

let n = 0;
const ok = (cond, msg) => { assert.ok(cond, msg); n += 1; console.log(`ok ${n} - ${msg}`); };

// Version reporting: manifest is the single source, fallback cannot drift.
ok(proto.includes('getManifest'), 'extVersion reads manifest at runtime');
ok(proto.includes(`|| '${manifest.version}'`), 'protocol fallback equals manifest version');

// Manual pairing: unpaired never connects without the options click.
ok(conn.includes('pairRequested'), 'connection gates pairing on pairRequested');
ok(conn.includes('未配对：在扩展选项页填写 hub 地址并点「配对/连接」'), 'unpaired state tells the user to click pair');
ok(opts.includes('pairRequested: true'), 'options pair button sets pairRequested');
ok(bg.includes("'pairRequested'"), 'background persists/clears pairRequested');
ok(conn.includes('拒绝了配对；在选项页点「配对/连接」可重新请求'), 'rejected pairing stops until manual click');

// Revoke: delegated click (survives setHtml skip), custom dialog, ok checked.
ok(html.includes("box.addEventListener('click'"), 'site list uses delegated clicks');
ok(html.includes("confirmDialog({ title: '吊销配对'"), 'revoke uses custom confirm dialog');
ok(html.includes("r.ok !== true"), 'revoke checks hub ok field');
ok(html.includes('/api/ext/tokens/revoke'), 'revoke API wired');
ok(html.includes('/api/ext/nodes/rename'), 'rename API wired');
// Site rows: actions right-aligned as one group (columns), no per-button
// margin-left:auto spreading them by hint length (April 2026-12-25).
ok(html.includes('#siteList .siteactions { margin-left:auto;') && !html.includes('#siteList .linkrow button { margin-left:auto; }'), 'site actions right-aligned as a group');
ok(html.includes('class="ghost sm ph"'), 'missing revoke keeps column via placeholder');
// Pairing success copy stays minimal (no restart reassurance).
ok(!html.includes('无需重启') && !html.includes('不用重启'), 'pairing success has no restart copy');
// Revoke refreshes sidebar immediately: node sites dropped, selection
// cleared via showOverview, lists refetched without page reload.
ok(html.includes("site.endsWith('@' + node)") && html.includes('showOverview();'), 'revoke drops node sites and clears selection');
ok(html.includes('loadTasks(true); loadStatus(true);'), 'revoke refetches sidebar lists');
// Options pairing progress: waiting/authorized/rejected/timeout all update.
ok(!html.includes('diagClose'), 'diagnostics drawer has no close button (top icon/Esc toggle)');
ok(opts.includes('已发送配对请求，等待 hub 授权') && opts.includes('配对成功，已连接 hub')
  && opts.includes('配对被拒绝') && opts.includes('配对超时'), 'options pairing progress states');

// Sites area: paired nodes only, no delete-site anywhere.
ok(!html.includes('data-delsite') && !html.includes('删除站点'), 'no delete-site UI');
ok(!web.includes('/api/sites/remove'), 'no delete-site API route');
ok(html.includes('暂无已配对节点'), 'sites area empty state is nodes-only');

// No top chat tab bar; sidebar selection + page-current mark.
ok(!html.includes('agent_bridge_tabs') || html.includes("removeItem('agent_bridge_tabs')"), 'tab bar state only cleared, never rendered');
ok(!html.includes('curmark') && html.includes('.taskitem.cur .st') && html.includes('isPageCurrent'), 'page-current is outer ring on state dot, no triangle');
ok(html.includes('sameTask(selected, { site, ...task })'), 'sidebar selection highlight wired');
// Single list (April 2026-12-25): no focus area, no pins, sessions have
// no offline state (node/site level in group header), Main first + recent sort.
ok(!html.includes('focusgroup') && !html.includes('pinbtn') && !html.includes('关注'), 'no focus area / pin buttons');
ok(!html.includes("state: 'off'"), 'session rows have no offline state');
ok(html.includes("a[0].kind === 'main'") && html.includes('recentAt(site, b[0])'), 'Main chat first, then recent-use sort');
// Open failure: bounded wait, previous selection/content restored.
ok(html.includes("'/api/session/open', { ...t, full: !myTx.messages.length }, 25000"), 'open has 25s UI timeout');
ok(html.includes('t.favIconUrl') && html.includes("'/favicon/' + fam + '.svg'") && !html.includes('hark.com/favicon.ico'), 'extension-reported favicon, hub built-in fallback (no external favicon.ico)');
ok(html.includes('provider(site, unavail)') && html.includes('grayscale(1)'), 'offline favicon grayscale');
ok(html.includes('const shownTasks = offline ? []'), 'offline site shows name only, no sessions');
ok(html.includes('.taskitem .st.busy { background:var(--ok)') && html.includes('border-radius:50%; background:var(--mut)'), 'session colors: busy green, idle gray solid');
ok(html.includes("ag.kind === 'idle' ? ''"), 'site header state text only when not idle');
ok(html.includes('prevSelected') && html.includes('selected = prevSelected; tx = prevTx'), 'open failure restores previous selection/content');
ok(html.includes('hub 返回的是其它会话'), 'showing for a different conversation id toasts and restores, never silent');

// Send/read: target locked at send start, read identity guarded.
ok(html.includes("{ ...target, text: t }"), 'send posts to the locked target');
ok(html.includes('selected !== me || tx !== myTx'), 'read/open late results cannot land in another chat');

// Settings: number fields validated, port range checked, restart wired.
ok(html.includes("path === 'web.port'"), 'settings validates web.port');
ok(html.includes('需要有效数字'), 'settings rejects empty/invalid numbers instead of writing 0');
ok(html.includes('/api/restart') && html.includes('/api/config'), 'settings save/restart APIs wired');

// Session lifecycle endpoints (list/create/delete/send/read/open/stop/decide).
for (const ep of ['/api/tasks', '/api/session/create', '/api/session/open', '/api/session/read',
  '/api/session/send', '/api/session/stop', '/api/session/decide', '/api/session/older']) {
  ok(html.includes(ep), `session endpoint wired: ${ep}`);
}
ok(html.includes("manage(t, 'delete')") && html.includes("manage(t, 'archive')")
  && html.includes("manage(t, 'rename'"), 'session rename/archive/delete actions wired');
ok(html.includes('/api/ext/pair/approve') && html.includes('/api/ext/pair/reject'),
  'pair approve/reject endpoints wired');
ok(html.includes('extStaleBanner') && html.includes('bundledExtVersion'),
  'extension stale-version banner wired');
const optsHtml = read('extension/options.html');
ok(optsHtml.includes('id="pair"') && optsHtml.includes('id="unpair"'),
  'options page has manual pair + disconnect buttons');
// One hub address per extension: single field, no save/re-pair buttons.
ok(optsHtml.includes('id="address"') && !optsHtml.includes('id="host"') && !optsHtml.includes('id="port"')
  && !optsHtml.includes('id="save"') && !optsHtml.includes('id="repair"'),
  'options page single hub address field only');
ok(opts.includes('hubUrlFromAddress') && opts.includes('addressOfHubUrl'),
  'options uses single-address parse/display');
ok(opts.includes('paused: true'), 'disconnect pauses the extension');
// Options page shows the runtime manifest version, never a literal.
ok(optsHtml.includes('id="ext-version"')
  && opts.includes("chrome.runtime.getManifest().version")
  && !opts.includes(manifest.version),
  'options version from runtime manifest, not hard-coded');

// Structured op logs + complex-scenario stress coverage (2026-12-24).
ok(hubRs.includes('pub fn op(') && hubRs.includes('op={op} site={site} id='), 'hub structured op log format');
for (const op of ['"open"', '"send"', '"rename"', '"remove"', '"create"']) {
  ok(sess.includes(`bus.op(${op}`), `session op log: ${op}`);
}
ok(conn.includes('op=${method} req=${id} site=${site} ms='), 'extension dispatch structured log');
ok(sess.includes('frequent_switching_never_crosses_content')
  && sess.includes('concurrent_switches_last_wins_no_cross')
  && sess.includes('send_during_switch_lands_on_locked_target')
  && sess.includes('disconnect_mid_switch_errors_then_recovers')
  && sess.includes('rename_then_switch_by_id_and_delete_then_switch')
  && sess.includes('collapsed_sidebar_and_id_only_ref_still_switch'),
  'rust stress scenarios present');

// Assistant markdown rendering (April: muse display_text shown raw
// with "- " lists and "**bold**"). Extract the renderer and run it.
{
  const m = html.match(/\[md-renderer\][\s\S]*?(function mdInline[\s\S]*?)\/\/ \[\/md-renderer\]/);
  ok(!!m, 'md renderer present');
  const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const mdToHtml = new Function('esc', m[1] + '; return mdToHtml;')(esc);
  const sample = '结论如下：\n\n- 第一项 **加粗**\n- 第二项 `code`\n\n1. 步骤一\n2. 步骤二\n\n| 列 | 值 |\n|---|---|\n| a | **b** |\n\n```js\nconst x = 1 < 2;\n```\n\n[链接](https://example.com) 和 <script>alert(1)</script>';
  const out = mdToHtml(sample);
  ok(out.includes('<ul><li>第一项 <strong>加粗</strong></li>'), 'md list + bold rendered');
  ok(out.includes('<code>code</code>'), 'md inline code rendered');
  ok(out.includes('<ol><li>步骤一</li><li>步骤二</li></ol>'), 'md ordered list rendered');
  ok(out.includes('<table>') && out.includes('<td><strong>b</strong></td>'), 'md table rendered');
  ok(out.includes('<pre><code>const x = 1 &lt; 2;</code></pre>'), 'md fenced code escaped');
  ok(out.includes('<a href="https://example.com"'), 'md link rendered');
  ok(!out.includes('<script>') && out.includes('&lt;script&gt;'), 'md XSS escaped');
  ok(!mdToHtml('[x](javascript:alert(1))').includes('href="javascript:'), 'md javascript: link rejected');
  ok(html.includes("body.innerHTML = mdToHtml(m.text)"), 'assistant text goes through md renderer');
}
// Remote sync verification + muse runtime candidates.
{
  const adapter = read('rs/hub/src/adapter.rs');
  ok(adapter.includes('op=remote_sync') && adapter.includes('remote_matches'), 'remote sync verifies current id + op log');
  const museApi = read('page/muse/api.js');
  ok(museApi.includes('runtimeCandidates') && museApi.includes('readyState='), 'muse runtime multi-candidate + diagnostics');
  ok(museApi.includes('wakeRuntime') && museApi.includes('retainForDocument') && museApi.includes('activeRuntime='), 'muse idle-released runtime wake + retain + shape diag');
}

// Sidebar order (April 2026-12-25, final): availability first, then
// muse before hark — available muse, available hark, unavailable
// muse, unavailable hark. Full error only in tooltip.
{
  const m = html.match(/\/\/ \[site-order\][\s\S]*?\n([\s\S]*?)\n  \/\/ \[\/site-order\]/);
  ok(!!m, 'site-order block present');
  const orderOf = (taskLists, offline = []) => {
    const status = { sites: Object.keys(taskLists).map((site) => ({ site })) };
    const splitSite = (k) => { const p = String(k).split('@'); return { family: p[0], browser: p[1] || null }; };
    const env = {
      taskLists, status,
      familyOf: (k) => splitSite(k).family,
      siteBrowserId: (s) => splitSite(s).browser,
      agentStateOf: (k) => ({ kind: offline.includes(k) ? 'offline' : 'idle' }),
    };
    const { siteOrder } = new Function('env', `with (env) { ${m[1]}\nreturn { siteOrder }; }`)(env);
    return Object.keys(taskLists).sort(siteOrder);
  };
  // Four tiers: available muse, available hark, unavailable muse,
  // unavailable hark (node name only breaks ties inside a tier).
  ok(JSON.stringify(orderOf({
      'hark@a': { error: 'x' }, 'muse@a': { error: 'x' },
      'hark@b': {}, 'muse@b': {},
    })) === JSON.stringify(['muse@b', 'hark@b', 'muse@a', 'hark@a']),
    'available muse > available hark > unavailable muse > unavailable hark');
  ok(JSON.stringify(orderOf({ 'hark@a': {}, 'muse@a': { error: 'x' } }))
      === JSON.stringify(['hark@a', 'muse@a']),
    'failed muse below available hark');
  ok(JSON.stringify(orderOf({ 'hark@a': {}, 'muse@a': {} }, ['muse@a']))
      === JSON.stringify(['hark@a', 'muse@a']),
    'offline muse below available hark');
  ok(JSON.stringify(orderOf({ 'hark@b': {}, 'muse@a': {}, 'hark@a': {}, 'muse@b': {} }))
      === JSON.stringify(['muse@a', 'muse@b', 'hark@a', 'hark@b']),
    'all available: muse tier before hark tier, node breaks ties');
  // Debugger recovery propagation (April 2026-12-25 22:04): page
  // recovered but taskLists error kept muse unavailable. The page
  // event must re-read tasks at once; once the fresh list clears the
  // error, muse returns to the first tier.
  ok(html.includes("e.kind === 'recovered' || e.kind === 'reconnected'"),
    'recovered/reconnected page event reloads task list immediately');
  ok(orderOf({ 'hark@a': {}, 'muse@a': {} })[0] === 'muse@a',
    'error cleared by fresh list: muse back in first tier');
  ok(html.includes("'加载失败'") && html.includes('errinfo') && html.includes('errdetail'),
    'sidebar error short in header, full detail behind i icon expand');
  ok(html.includes('provider(site, unavail)') && html.includes('.sitegroup.unavail .title .name'),
    'unavailable group header: grey favicon + grey struck name');
  ok(!html.includes('e.textContent = t.error'), 'no full error paragraph in sidebar');
}

// Favicon flicker (April 2026-12-25): sidebar rebuilds on polls must
// reuse the icon node, keep a sticky src when the reported favIconUrl
// briefly vanishes/alternates, remember failed srcs, and not toggle
// grayscale on short availability jitter.
{
  const m = html.match(/\/\/ \[provider-icon\][\s\S]*?\n([\s\S]*?)\n  \/\/ \[\/provider-icon\]/);
  ok(!!m, 'provider-icon block present');
  class FakeEl {
    constructor(tag) {
      this.tagName = tag; this.children = []; this.dataset = {};
      this.className = ''; this.attrs = {}; this.srcSets = 0; this._src = '';
    }
    setAttribute(k, v) { this.attrs[k] = v; }
    appendChild(c) { this.children.push(c); return c; }
    set src(v) { this.srcSets += 1; this._src = v; }
    get src() { return this._src; }
  }
  const env = {
    status: { tabs: [{ site: 'muse@a', favIconUrl: 'https://muse.ai/a.ico' }] },
    familyOf: (site) => String(site).split('@')[0],
    esc: (v) => String(v),
    document: { createElement: (tag) => new FakeEl(tag) },
    renderTasks: () => {},
    setTimeout: () => 1,
  };
  const P = new Function('env', `with (env) { ${m[1]}\nreturn { providerNode }; }`)(env);
  const node1 = P.providerNode('muse@a', false, 'sidebar', 1000);
  const img1 = node1.children[0];
  ok(img1.src === 'https://muse.ai/a.ico' && img1.width === 16 && img1.height === 16,
    'provider icon reported src + fixed 16x16');
  const node2 = P.providerNode('muse@a', false, 'sidebar', 2000);
  ok(node2 === node1 && img1.srcSets === 1,
    'same data refresh reuses icon node and does not reset src');
  env.status = { tabs: [] };
  P.providerNode('muse@a', false, 'sidebar', 3000);
  ok(img1.src === 'https://muse.ai/a.ico' && img1.srcSets === 1,
    'reported favicon briefly vanishing keeps sticky src (no fallback swap)');
  env.status = { tabs: [{ site: 'muse@a', favIconUrl: 'https://muse.ai/b.ico' }] };
  P.providerNode('muse@a', false, 'sidebar', 4000);
  P.providerNode('muse@a', false, 'sidebar', 7000);
  ok(img1.src === 'https://muse.ai/a.ico', 'alternating reported src not adopted immediately');
  P.providerNode('muse@a', false, 'sidebar', 8001);
  ok(img1.src === 'https://muse.ai/b.ico', 'persistent new reported src adopted after stable window');
  // Availability jitter: short off/on flips never toggle grayscale.
  P.providerNode('muse@a', true, 'sidebar', 9000);
  P.providerNode('muse@a', false, 'sidebar', 10000);
  ok(!node1.className.includes('off'), 'short unavailable jitter does not flash grayscale');
  P.providerNode('muse@a', true, 'sidebar', 11000);
  ok(!node1.className.includes('off'), 'unavailable still stabilizing');
  P.providerNode('muse@a', true, 'sidebar', 15001);
  ok(node1.className.includes('off'), 'persistent unavailable eventually grayscales');
  // Failed reported src falls back once and is never retried.
  env.status = { tabs: [{ site: 'hark@a', favIconUrl: 'https://hark.com/c.ico' }] };
  const harkNode = P.providerNode('hark@a', false, 'sidebar', 20000);
  const harkImg = harkNode.children[0];
  harkImg.onerror();
  ok(harkImg.src === '/favicon/hark.svg', 'failed reported favicon falls back to built-in');
  const sets = harkImg.srcSets;
  P.providerNode('hark@a', false, 'sidebar', 21000);
  ok(harkImg.src === '/favicon/hark.svg' && harkImg.srcSets === sets,
    'failed favicon src remembered, not retried on refresh');
  ok(html.includes('syncProviderIcons(list)') && html.includes('syncProviderIcons(quick)'),
    'sidebar/overview sync cached provider icons');
}

// Issue #12 review regressions — behaviour, not source strings:
// extract the actual console functions and run them against stubs
// (the Rust side covers ask baseline/cards/caps-HTTP/rename/older/
// concurrent-switch in cargo test).
{
  const extract = (re, label) => {
    const m = html.match(re);
    ok(!!m, label);
    return m[1];
  };
  const status = { caps: {
    'muse@node': { create: false, stop: false, rename: false, archive: false, unarchive: false, del: true, upload: false, download: false },
    'hark@node': { create: true, stop: false, rename: true, archive: true, unarchive: false, del: true, upload: true, download: true },
  } };
  const helpersCode = [
    extract(/(const urlIdOf = [^\n]+)/, 'urlIdOf present'),
    extract(/(const idOfTask = [^\n]+)/, 'idOfTask present'),
    extract(/(const sameTask = [^\n]+)/, 'sameTask present'),
    extract(/\/\/ \[caps-helpers\][\s\S]*?\n([\s\S]*?)\n  \/\/ \[\/caps-helpers\]/, 'caps helpers present'),
    extract(/\/\/ \[draft-store\][\s\S]*?\n([\s\S]*?)\n  \/\/ \[\/draft-store\]/, 'draft store present'),
  ].join('\n');
  const H = new Function('status', helpersCode +
    '; return { capsOf, uploadAllowed, downloadAllowed, createAllowed, idOfTask, sameTask, createDraftStore };')(status);
  // Caps gates: known-false closes every entry, known-true opens it.
  ok(H.uploadAllowed('muse@node') === false && H.downloadAllowed('muse@node') === false
    && H.createAllowed('muse@node') === false, 'muse caps close upload/download/create entries');
  ok(H.uploadAllowed('hark@node') === true && H.downloadAllowed('hark@node') === true
    && H.createAllowed('hark@node') === true, 'hark caps open upload/download/create entries');

  const A = { site: 'muse@node', name: 'Alpha', id: 'aaa', url: 'https://muse.ai/thread/aaa' };
  const B = { site: 'muse@node', name: 'Beta', id: 'bbb', url: 'https://muse.ai/thread/bbb' };
  const fileA = { name: 'A.txt', size: 3, type: 'text/plain' };
  const fileB = { name: 'B.txt', size: 3, type: 'text/plain' };

  // Draft store: failure merge is per site+session id, preserves
  // newer input, and never touches another session's draft.
  {
    const store = H.createDraftStore(H.sameTask, H.idOfTask);
    store.save(B, 'B new input', [fileB]);
    store.mergeFailed(A, 'A draft', [fileA]);
    ok(store.peek(B).text === 'B new input' && store.peek(B).files[0] === fileB,
      'failed A draft does not pollute B draft');
    ok(store.peek(A).text === 'A draft' && store.peek(A).files[0] === fileA,
      'failed A draft saved under A site+id');
    store.save(A, 'A newer input', []);
    store.mergeFailed(A, 'A failed text', [fileA]);
    ok(store.peek(A).text === 'A failed text\nA newer input',
      'mergeFailed keeps newer input after the failed text');
    const noId = { site: 'hark@node', name: 'Old name' };
    store.save(noId, 'draft', []);
    store.rename(noId, 'New name');
    ok(store.peek({ site: 'hark@node', name: 'New name' }).text === 'draft',
      'draft follows a rename when no id is known');
  }

  // Actual send(): A with attachment, switch to B while in flight,
  // A fails — B composer/draft untouched, A draft restored on return.
  const composerHelpers = extract(
    /(function saveComposerDraft[\s\S]*?function switchComposerDraft\(from, to\) \{[\s\S]*?\n  \})/,
    'composer draft helpers present');
  const sendCode = extract(/(const send = async \(\) => \{[\s\S]*?\n  \};)\n  \$\('#sendBtn'\)\.onclick = send;/,
    'send function present');
  const makeSendEnv = (over = {}) => {
    const draftStore = H.createDraftStore(H.sameTask, H.idOfTask);
    const env = {
      $: () => env.outText,
      outText: { value: '', style: {} },
      pending: [], selected: A,
      tx: { messages: [{ id: 'm0', role: 'assistant', text: 'old' }], stick: false, below: 0 },
      sending: false, draftStore,
      sameTask: H.sameTask, uploadAllowed: H.uploadAllowed,
      renderPending() {}, updateComposer() {}, dropThumb() {}, paintSending() {},
      renderTx() {}, readTx() {}, loadStatus() {},
      friendlyError: (e) => String(e?.message || e || ''),
      toast: (...a) => env.toasts.push(a), toasts: [],
      awaiting: new Map(), chatKeyOf: (t) => `web:${t.site}:${t.name}`,
      api: async () => ({}), apiForm: async () => ({}),
      FormData: class { append(k, v) { (this.parts ??= []).push([k, v]); } },
      ...over,
    };
    const fns = new Function('env',
      `with (env) { ${composerHelpers}\n${sendCode}\nreturn { send, saveComposerDraft, restoreComposerDraft, switchComposerDraft }; }`)(env);
    return { env, ...fns };
  };
  {
    status.caps['muse@node'] = { ...status.caps['muse@node'], upload: true };
    let rejectSend;
    const { env, send, switchComposerDraft } = makeSendEnv({
      apiForm: () => new Promise((_, rej) => { rejectSend = rej; }),
    });
    env.draftStore.save(B, 'B draft', [fileB]);
    env.outText.value = 'A draft'; env.pending = [fileA];
    const inFlight = send();
    // Switch to B while A's send is in flight; type new input there.
    env.selected = B; switchComposerDraft(A, B);
    env.tx = { messages: [], stick: false, below: 0 };
    env.outText.value = 'B new input';
    rejectSend(new Error('boom'));
    await inFlight;
    ok(env.selected === B && env.outText.value === 'B new input'
      && env.pending.length === 1 && env.pending[0] === fileB,
      'send failure after switching does not pollute B composer');
    ok(env.draftStore.peek(A).text === 'A draft' && env.draftStore.peek(A).files[0] === fileA,
      'failed draft saved to original session A');
    ok(env.toasts.some(([m]) => m.includes('草稿已保存到「Alpha」')), 'failure toast names the draft session');
    // Returning to A restores exactly its failed draft; B's survives.
    env.selected = A; switchComposerDraft(B, A);
    ok(env.outText.value === 'A draft' && env.pending[0] === fileA, 'returning to A restores failed draft');
    ok(env.draftStore.peek(B).text === 'B new input' && env.draftStore.peek(B).files[0] === fileB,
      'B draft preserved across the round trip');
  }
  {
    // Failure while still on A, with newer input typed in flight:
    // both survive, failed first, nothing overwritten.
    let rejectSend;
    const { env, send } = makeSendEnv({
      apiForm: () => new Promise((_, rej) => { rejectSend = rej; }),
    });
    env.outText.value = 'A draft'; env.pending = [fileA];
    const inFlight = send();
    env.outText.value = 'newer input'; env.pending = [fileB];
    rejectSend(new Error('boom'));
    await inFlight;
    ok(env.outText.value === 'A draft\nnewer input', 'same-session failure merges ahead of newer input');
    ok(env.pending.length === 2 && env.pending[0] === fileA && env.pending[1] === fileB,
      'same-session failure keeps failed + newer attachments');
  }
  {
    // Attachments queued before caps arrived: send refuses, draft kept.
    status.caps['muse@node'] = { ...status.caps['muse@node'], upload: false };
    let calls = 0;
    const { env, send } = makeSendEnv({
      api: async () => { calls += 1; }, apiForm: async () => { calls += 1; },
    });
    env.outText.value = 'hi'; env.pending = [fileA];
    await send();
    ok(calls === 0 && env.outText.value === 'hi' && env.pending[0] === fileA,
      'send with attachments to upload=false site sends nothing, keeps draft');
  }
  {
    // Success after switching: local message must not land in B.
    let resolveSend;
    const { env, send } = makeSendEnv({
      api: () => new Promise((res) => { resolveSend = res; }),
    });
    env.outText.value = 'hello A'; env.pending = [];
    const inFlight = send();
    env.selected = B;
    env.tx = { messages: [], stick: false, below: 0 };
    resolveSend({});
    await inFlight;
    ok(env.tx.messages.length === 0, 'successful A send does not push local message into B');
    ok(env.awaiting.get('web:muse@node:Alpha')?.baseCount === 1,
      'awaiting baseline captured from A at send start');
  }

  // Attachment entries: file picker, paste, drop — all gated by caps.
  {
    const addFilesCode = extract(/(const pasteName = [\s\S]*?const addFiles = [\s\S]*?\n  \};)\n  const outText/,
      'addFiles present');
    const pasteCode = extract(/(outText\.addEventListener\('paste', [\s\S]*?\n  \}\);)/, 'paste handler present');
    const dropCode = extract(/(const dragHasFiles = [^\n]+\n[\s\S]*?txCol\.addEventListener\('drop', [\s\S]*?\n  \}\);)/,
      'drop handler present');
    const attachCode = extract(/(\$\('#attachBtn'\)\.onclick = [^\n]+)/, 'attach button handler present');
    const makeAttachEnv = (selected) => {
      const handlers = {};
      const env = {
        selected, pending: [], toasts: [],
        uploadAllowed: H.uploadAllowed,
        toast: (...a) => env.toasts.push(a),
        renderPending() {}, updateComposer() {},
        fmtSize: (n) => n + ' B',
        MAX_FILE_BYTES: 32 * 1024 * 1024, MAX_TOTAL_BYTES: 64 * 1024 * 1024,
        outText: { addEventListener: (ev, fn) => { handlers[ev] = fn; }, focus() {} },
        txCol: { addEventListener: (ev, fn) => { handlers['tx:' + ev] = fn; } },
        composerEl: { classList: { add() {}, remove() {} } },
        fileInputClicks: 0,
        $: (sel) => sel === '#fileInput'
          ? { click: () => { env.fileInputClicks += 1; } }
          : env.attachBtn,
        attachBtn: {},
      };
      const fns = new Function('env',
        `with (env) { ${addFilesCode}\n${pasteCode}\n${dropCode}\n${attachCode}\nreturn { addFiles }; }`)(env);
      return { env, handlers, ...fns };
    };
    const HK = { site: 'hark@node', name: 'Proj', id: 'ppp' };
    // muse upload=false: picker never opens, paste/drop queue nothing.
    {
      const { env, handlers, addFiles } = makeAttachEnv(A);
      env.attachBtn.onclick();
      ok(env.fileInputClicks === 0, 'attach button does not open picker when upload=false');
      ok(addFiles([fileA]) === false && env.pending.length === 0, 'file select queues nothing when upload=false');
      handlers.paste({ clipboardData: { files: [fileA], items: [] }, preventDefault() {} });
      ok(env.pending.length === 0, 'paste queues nothing when upload=false');
      handlers['tx:drop']({ dataTransfer: { types: ['Files'], files: [fileA] }, preventDefault() {} });
      ok(env.pending.length === 0, 'drop queues nothing when upload=false');
    }
    // hark upload=true: every entry queues.
    {
      const { env, handlers, addFiles } = makeAttachEnv(HK);
      env.attachBtn.onclick();
      ok(env.fileInputClicks === 1, 'attach button opens picker when upload=true');
      ok(addFiles([fileA]) === 1 && env.pending.length === 1, 'file select queues when upload=true');
      handlers.paste({ clipboardData: { files: [fileB], items: [] }, preventDefault() {} });
      ok(env.pending.length === 2, 'paste queues when upload=true');
      handlers['tx:drop']({ dataTransfer: { types: ['Files'], files: [{ name: 'C.txt', size: 1, type: 'text/plain' }] }, preventDefault() {} });
      ok(env.pending.length === 3, 'drop queues when upload=true');
    }
  }

  // Download/preview entries follow caps.download.
  {
    const renderCode = extract(/(function renderAttachment\(a\) \{[\s\S]*?\n  \})\n  \/\/ The API needs the bearer/,
      'renderAttachment present');
    const el = () => ({
      children: [], style: {}, dataset: {},
      appendChild(c) { this.children.push(c); return c; },
      append(...cs) { this.children.push(...cs); },
    });
    const fetched = [];
    const render = (selected, att) => new Function('env',
      `with (env) { ${renderCode}\nreturn renderAttachment; }`)({
      selected, downloadAllowed: H.downloadAllowed, idOfTask: H.idOfTask,
      fmtAttSize: (n) => (Number.isFinite(n) && n > 0) ? (n < 1024 ? n + ' B' : n < 1048576 ? (n / 1024).toFixed(1) + ' KB' : (n / 1048576).toFixed(1) + ' MB') : '',
      document: { createElement: () => el() },
      fetchAttachment(q) { fetched.push(q); }, openLightbox() {},
    })(att);
    const texts = (box) => box.children.map((c) => c.textContent || '');
    const museBox = render(A, { name: 'a.pdf', kind: 'file' });
    ok(!texts(museBox).some((t) => t.includes('下载') || t.includes('预览')),
      'no download/preview entry when download=false');
    const harkBox = render({ site: 'hark@node', name: 'Proj', id: 'ppp' }, { name: 'a.pdf', kind: 'file' });
    ok(texts(harkBox).some((t) => t.includes('下载')) && texts(harkBox).some((t) => t.includes('预览')),
      'download/preview entries present when download=true');
    // A12: the attachment query (also the blob-cache key) carries the
    // session id — same name + same file in two sessions must not collide.
    const dlQuery = (box) => { box.children.find((c) => (c.textContent || '').includes('下载')).onclick(); return fetched[fetched.length - 1]; };
    const q1 = dlQuery(render({ site: 'hark@node', name: 'Proj', id: 'ppp', url: 'https://hark.com/project/ppp' }, { name: 'a.pdf', kind: 'file' }));
    const q2 = dlQuery(render({ site: 'hark@node', name: 'Proj', id: 'qqq', url: 'https://hark.com/project/qqq' }, { name: 'a.pdf', kind: 'file' }));
    ok(q1.includes('&id=ppp') && q2.includes('&id=qqq') && q1 !== q2,
      'attachment query/blob key carries session id, same-name sessions differ');
  }

  // Create entry: muse closed with explicit error, hark opens dialog.
  {
    const createCode = extract(/(async function createTask\(site\) \{[\s\S]*?\n  \})\n  async function doCreate/,
      'createTask present');
    const run = async (site) => {
      const env = {
        createAllowed: H.createAllowed,
        familyOf: (k) => String(k).split('@')[0],
        toasts: [], dialogs: 0,
        toast: (...a) => env.toasts.push(a),
        dialog: () => { env.dialogs += 1; },
        doCreate: async () => {},
      };
      await new Function('env', `with (env) { ${createCode}\nreturn createTask; }`)(env)(site);
      return env;
    };
    const muse = await run('muse@node');
    ok(muse.dialogs === 0 && muse.toasts.some(([m]) => m.includes('已关闭') && m.includes('Main')),
      'muse create entry errors explicitly, no dialog');
    const hark = await run('hark@node');
    ok(hark.dialogs === 1, 'hark create entry opens first-message dialog');
  }

  // muse api.js create: closed before any gateway call.
  {
    const museApi = read('page/muse/api.js');
    let gatewayCalls = 0;
    const win = { __hatchEarlyGatewayRuntimeState: { activeRuntime: {
      getSnapshot: () => ({ isConnected: true,
        sendRequest: async () => { gatewayCalls += 1; return {}; }, onEvent() {} }),
    } } };
    const out = JSON.parse(await new Function('window', 'localStorage', 'location', 'document',
      'return ' + museApi.replace('{{=req}}', JSON.stringify({ op: 'create', text: 'new chat' })))(
      win, { getItem: () => null, setItem() {} }, { href: 'https://muse.ai/' }, { readyState: 'complete' }));
    ok(out.error?.includes('已关闭') && gatewayCalls === 0,
      'muse api create errors with zero gateway calls (nothing sent to Main)');
  }

  // Installer copy is the behaviour here (no pwsh in CI linux):
  // manual pairing, default extension driver.
  const install = read('install.ps1');
  ok(install.includes("$Driver = 'extension'"), 'installer defaults to extension driver');
  ok(install.includes('MANUAL pairing') && install.includes('Pair/Connect')
    && !install.includes('auto-connects and requests pairing'),
    'installer instructs manual pairing');
  ok(web.includes('deps.sessions.send(&r, &text, files).await'), 'console send awaits submission');
}
// Issue #12 item 6 + #13 item 3 console behaviour: cross-round card
// expiry, page-elsewhere banner (both directions), re-select resync.
{
  const extract = (re, label) => {
    const m = html.match(re);
    ok(!!m, label);
    return m[1];
  };
  const code = [
    extract(/(const urlIdOf = [^\n]+)/, 'urlIdOf present (remote-sync)'),
    extract(/(const nameUnknown = [^\n]+)/, 'nameUnknown present'),
    extract(/(const idOfTask = [^\n]+)/, 'idOfTask present (remote-sync)'),
    extract(/(const isPageCurrent = \(site, task\) => \{[\s\S]*?\};)/, 'isPageCurrent present'),
    extract(/\/\/ \[remote-sync\][\s\S]*?\n([\s\S]*?)\n  \/\/ \[\/remote-sync\]/, 'remote-sync helpers present'),
    extract(/\/\/ \[pending-card\][\s\S]*?\n([\s\S]*?)\n  \/\/ \[\/pending-card\]/, 'pending-card helper present'),
  ].join('\n');
  const env = {
    status: { current: { 'muse@node': { id: 'bbb', name: 'Beta', url: 'https://muse.ai/thread/bbb' } } },
    taskLists: { 'muse@node': { tasks: [
      { id: 'aaa', name: 'Alpha', url: 'https://muse.ai/thread/aaa' },
      { id: 'bbb', name: 'Beta', url: 'https://muse.ai/thread/bbb' },
    ] } },
  };
  const H = new Function('env',
    `with (env) { ${code}\nreturn { remoteDiffers, remoteCurrentTask, pendingCardMessageId }; }`)(env);
  const A = { site: 'muse@node', name: 'Alpha', id: 'aaa', url: 'https://muse.ai/thread/aaa' };
  const B = { site: 'muse@node', name: 'Beta', id: 'bbb', url: 'https://muse.ai/thread/bbb' };
  ok(H.remoteDiffers('muse@node', A) === true, 'remote current B differs from selected A');
  ok(H.remoteDiffers('muse@node', B) === false, 'remote current B matches selected B');
  env.status = { current: {} };
  ok(H.remoteDiffers('muse@node', A) === false, 'no remote current: no divergence claimed');
  env.status = { current: { 'muse@node': { id: 'bbb', name: 'https://muse.ai/thread/bbb', url: 'https://muse.ai/thread/bbb' } } };
  const remote = H.remoteCurrentTask('muse@node');
  ok(remote && remote.id === 'bbb' && remote.name === 'Beta',
    '查看该会话 target resolves remote current by identity to the listed task');
  // Pending card scope mirrors the hub.
  const card = (id, selected = null) => ({ id, role: 'assistant', approval: { messageId: id, selected, options: ['A', 'B'] } });
  const user = (id) => ({ id, role: 'user', text: 'q' });
  const asst = (id) => ({ id, role: 'assistant', text: 'answer' });
  ok(H.pendingCardMessageId([user('u1'), card('old'), user('u2'), asst('a2')]) === '',
    'cross-round card is not pending in the transcript');
  ok(H.pendingCardMessageId([user('u1'), card('cur'), asst('a1')]) === 'cur',
    'current-round card stays pending');
  ok(H.pendingCardMessageId([card('early'), card('late', 'A')]) === '',
    'earlier unselected behind selected last card is not pending');
  ok(html.includes('b.disabled = done || expired') && html.includes('已过期（后续已有新消息）'),
    'expired card buttons disabled and labelled expired');
  // Banner offers both directions; re-select resyncs when diverged.
  ok(html.includes('data-act="follow">查看该会话</button>')
    && html.includes('data-act="resync">重新同步</button>'),
    'page-elsewhere banner has 查看该会话 + 重新同步 buttons');
  ok(html.includes('follow.onclick = () => selectTask(remote)'),
    '查看该会话 selects the remote-current task (hub follows browser)');
  ok(html.includes(`b.querySelector('[data-act="resync"]').onclick = () => selectTask(t);`),
    '重新同步 re-opens the selected task (browser follows hub)');
  ok(html.includes('sameTask(selected, t) && tx.showing && !tx.opening && !remoteDiffers(t.site, t)) { readTx(); return; }'),
    're-selecting diverged chat falls through to open, not readTx only');
}

// Left/right shell (April 2026-12-25): full-height sidebar with
// logo + search + collapse on top; right column top bar in the exact
// order session, node, agent, spacer, connection, log, settings.
{
  const idx = (x) => html.indexOf(x);
  ok(idx('class="shell"') > 0 && idx('id="sidebar"') > idx('class="shell"')
    && idx('class="right"') > idx('id="sidebar"'),
    'shell: sidebar column before right column, no full-width header');
  ok(idx('id="logoBtn"') < idx('id="taskSearch"')
    && idx('id="taskSearch"') < idx('id="toggleList"')
    && idx('id="toggleList"') < idx('id="taskList"'),
    'sidebar top: logo, search, collapse icon');
  const order = ['id="taskTitle"', 'id="nodeName"', 'id="agentBar"', 'class="barspacer"',
    'id="statusBtn"', 'id="diagBtn"', 'id="settingsBtn"'].map(idx);
  ok(order.every((v, i) => v > 0 && (i === 0 || v > order[i - 1])),
    'rightbar order: session, node, agent, spacer, connection, log, settings');
  ok(html.includes('grid-template-columns:min(var(--sidew),45vw) minmax(0,1fr)')
    && html.includes('body.side-collapsed .shell { grid-template-columns:64px'),
    'sidebar full-height column; collapsed is a 64px rail');
  ok(html.includes('body.side-collapsed .listsearch')
    && html.includes('body.side-collapsed .taskitem .n')
    && html.includes('body.side-collapsed .sitegroup .title .name'),
    'collapsed hides search box and text labels');
  ok(html.includes("localStorage.setItem('agent_bridge_side_collapsed'")
    && html.includes("localStorage.getItem('agent_bridge_hidelist') === '1'")
    && html.includes("btn.setAttribute('aria-expanded', String(!collapsed))"),
    'collapse persisted, old hide-list migrates, aria-expanded synced');
  ok(html.includes("q.value = ''; renderTasks();"),
    'collapsing clears the now-hidden search filter');
  ok(html.includes("e.key === 'Enter' && first") && html.includes("e.key === 'ArrowDown' && first")
    && html.includes("ev.key.toLowerCase() === 'k'"),
    'search keyboard: Enter first match, ArrowDown into list, Ctrl+K palette kept');
  ok(html.includes("setText(st, '未选择会话')") && html.includes('bar.hidden = false; // rightbar always shows agent state'),
    'agent state always in rightbar (no-session and idle included)');
  ok((html.match(/id="agentBar"/g) || []).length === 1
    && idx('id="agentBar"') < idx('id="conv"'),
    'agent bar only in rightbar, not duplicated above composer');
  ok(html.includes('id="heartbeat"') && html.includes('function heartbeatInfo()')
    && html.includes('status?.lastPing') && html.includes('muse runtime 快照健康检查')
    && html.includes('不保证发送/列表一定成功'),
    'connection status shows heartbeat age; muse scope is runtime snapshot, no send guarantee claimed');
  ok(html.includes('body.show-tx .col.list { display:none; }')
    && html.includes('body:not(.show-tx) .right main { display:none; }'),
    'mobile: list and conversation exclusive, rightbar entries stay reachable');
  ok(html.includes('#taskTitle { flex:1 1 0; min-width:0; max-width:34vw;')
    && html.includes('#nodeName { flex:none; min-width:0; max-width:18ch;'),
    'long session/node names truncate in rightbar');
}


// Transcript freshness + order (April 2026-12-25 screenshot pair):
// fresh history order authoritative, local echo survives stale
// history, single-option dashed selector decidable, awaiting poll
// fallback is seconds even hidden/event-driven.
{
  const m = html.match(/\/\/ \[merge-tx\]\n([\s\S]*?)\n  \/\/ \[\/merge-tx\]/);
  ok(!!m, 'merge-tx block present');
  const isOurSend = (msg, text) => msg.role === 'user' && msg.text === text;
  const merge = (cached, fresh) => {
    const tx = { messages: cached, loading: false };
    new Function('tx', 'isOurSend', `${m[1]}\nmergeTx(arguments[2]);`)(tx, isOurSend, fresh);
    return tx.messages;
  };
  const msg = (id, text, role = 'assistant', extra = {}) => ({ id, text, role, date: '2026-12-25', time: '22:36', attachments: [], ...extra });
  // Adjacent assistant inversion: cache guessed 下一步 first, fresh
  // server order 已压缩 -> 下一步 must win verbatim.
  let out = merge([msg('next', '下一步')], [msg('compact', '已压缩，boss。'), msg('next', '下一步')]);
  ok(out.map((x) => x.id).join(',') === 'compact,next', 'fresh order wins over cached adjacent inversion');
  // Same minute + missing timestamp: no time sorting anywhere.
  out = merge([], [msg('compact', '已压缩'), { ...msg('next', '下一步'), time: '', date: '' }]);
  ok(out.map((x) => x.id).join(',') === 'compact,next', 'same-minute/no-ts order preserved');
  // No overlap stale window must not append after newer cache.
  out = merge([msg('next', '下一步')], [msg('compact', '已压缩')]);
  ok(out.map((x) => x.id).join(',') === 'compact', 'no-overlap fresh replaces, never appends stale window');
  // Older prefix before overlap kept; repeated identical text with
  // distinct ids both kept (no fuzzy same-minute dedup).
  out = merge([msg('old', '旧'), msg('a1', '已压缩'), msg('a2', '已压缩')],
    [msg('a1', '已压缩'), msg('a2', '已压缩'), msg('new', '新回复')]);
  ok(out.map((x) => x.id).join(',') === 'old,a1,a2,new', 'older prefix + repeated text ids preserved');
  // Screenshot acceptance: local send echo survives history that has
  // not caught up, then reply + single-option card land in order.
  const local = msg('local-1', '是否建议来一轮代码性能、资源、响应速度优化', 'user', { local: true });
  out = merge([msg('prev', '已压缩，boss。等你装 v0.23.41…'), local],
    [msg('prev', '已压缩，boss。等你装 v0.23.41…')]);
  ok(out.some((x) => x.local), 'local send echo survives stale history');
  const reply = msg('r1', '建议，boss，但先测量后优化…', 'assistant',
    { approval: { kind: 'choice', messageId: 'r1', options: ['来一轮性能优化'], selected: null } });
  out = merge(out, [msg('prev', '已压缩，boss。等你装 v0.23.41…'),
    msg('u1', '是否建议来一轮代码性能、资源、响应速度优化', 'user'), reply]);
  ok(out.map((x) => x.id).join(',') === 'prev,u1,r1'
    && out[2].approval.options[0] === '来一轮性能优化',
    'user + reply + single-option card land in server order, echo replaced');
  ok(html.includes('.approval.choice { border-style:dashed;'), 'choice selector dashed like muse page');
  ok(html.includes("await api('POST', '/api/session/decide'") && html.includes('op=decide site=')
    && html.includes('awaiting.set(chatKeyOf(target)'),
    'decide posts option, logs latency, awaits reply with fast poll');
  ok(html.includes('awaitingReply ? 1000') && html.includes("document.visibilityState !== 'visible' && !awaitingReply")
    && html.includes('Math.min(awaitingReply ? 5000 : 15000'),
    'awaiting poll 1s, hidden console keeps polling, fail cap 5s');
  ok(html.includes("'/api/session/read', { ...me, full: !myTx.messages.length }, 25000")
    && html.includes('op=transcript_reply') && html.includes('op=transcript_read'),
    'read bounded 25s with latency logs');
  const museApi = read('page/muse/api.js');
  ok(museApi.includes('arr.length < 1') && museApi.includes('Preserve chat_events server order'),
    'single-option card parsed; history order verbatim');
}

console.log(`console-contract: ${n} checks passed`);
