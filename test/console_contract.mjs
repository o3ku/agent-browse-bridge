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
const html = read('public/index.html');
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
ok(opts.includes('paused: true'), 'disconnect pauses the extension');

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

// Sidebar order + short error line (April 2026-12-25): available
// first grouped by node muse-before-hark; offline/failed sink,
// still muse-before-hark; full error only in tooltip.
{
  ok(html.includes('siteUnavailable') && html.includes("agentStateOf(k).kind === 'offline'"),
    'unavailable sites sink in sidebar order');
  ok(html.includes("'加载失败'") && html.includes('errinfo') && html.includes('errdetail'),
    'sidebar error short in header, full detail behind i icon expand');
  ok(html.includes('provider(site, unavail)') && html.includes('.sitegroup.unavail .title .name'),
    'unavailable group header: grey favicon + grey struck name');
  ok(!html.includes('e.textContent = t.error'), 'no full error paragraph in sidebar');
}

// Issue #12 regressions.
const museRs = read('rs/hub/src/muse.rs'), extRs = read('rs/hub/src/ext.rs'), install = read('install.ps1');
ok(!museRs.includes('*self.history_limit.lock() = (*self.history_limit.lock()'), 'load_older single guard (no self-lock)');
ok(!extRs.includes('last_urls.lock().remove(&old) { self.last_urls.lock()'), 'rename single guard (no self-lock)');
ok(web.includes('deps.sessions.send(&r, &text, files).await') && !web.includes('tokio::spawn(async move { let _ = d.sessions.send'), 'console send awaits submission');
ok(sess.includes('let baseline = a.read_state') && hubRs.includes('s.after_user != baseline'), 'ask baseline guards stale reply');
ok(!sess.includes('if timed_out { String::new() }'), 'ask timeout keeps partial');
ok(!html.includes("void doCreate(site, '');") || html.includes('需要用首条消息开启新会话'), 'create asks first message');
ok(html.includes('caps.upload === false'), 'attach disabled when caps.upload false');
ok(install.includes("$Driver = 'extension'"), 'installer defaults to extension driver');
console.log(`console-contract: ${n} checks passed`);
