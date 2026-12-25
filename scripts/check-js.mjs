#!/usr/bin/env node
// Syntax-check every piece of JavaScript the hub ships as text:
//
//   1. page/**/*.js — in-page scripts. They are never run by the hub; pages.rs sends them to the
//      browser as strings after replacing `{{name}}` (JSON literal) and `{{=name}}` (raw insert).
//      An ALL-CAPS placeholder is a shared fragment (`{{=CHOICES}}` = page/_shared/_choices.js, the
//      adapters pass the fragment text as the raw value), so it is inlined for real — that also
//      checks the fragment in the context it lands in. Any other placeholder becomes `null`, which
//      parses in every position one is actually used in: expression (`l === {{=want}}`),
//      destructuring (`const {base} = {{=parts}}`), and inside a string literal
//      (`'[data-message-id="{{=messageId}}"]'`). This checks syntax only, not the rendered script.
//   2. extension/**/*.js — the dedicated extension (issue #4). Plain ES modules, checked as-is.
//   3. The inline <script> blocks of public/index.html (the web console). Extracted code is padded
//      with blank lines so `node --check` reports the line number in the HTML file.
//
// Usage: node scripts/check-js.mjs   (from anywhere; paths resolve from this file)
// Exit code 1 if any file fails, with the `node --check` output for each failure.

import { spawnSync } from 'node:child_process';
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const PLACEHOLDER = /\{\{(=?)([A-Za-z0-9_]+)\}\}/g;

// Substitute placeholders the way pages.rs would, with dummy values (see header). Returns
// { code } or { error } for a placeholder shape pages.rs would not substitute either.
function render(src) {
  let code = src;
  for (let depth = 0; depth < 5; depth += 1) {
    let changed = false;
    code = code.replace(PLACEHOLDER, (whole, _raw, name) => {
      changed = true;
      if (/^[A-Z][A-Z0-9_]*$/.test(name)) {
        try {
          return readFileSync(join(root, 'page', '_shared', `_${name.toLowerCase()}.js`), 'utf8');
        } catch {
          return whole; // reported as unrecognised below
        }
      }
      return 'null';
    });
    if (!changed) break;
  }
  const leftover = code.match(/\{\{[\s\S]*?\}\}/);
  return leftover ? { error: `unrecognised placeholder ${leftover[0]} (pages.rs only substitutes {{name}} / {{=name}}; ALL-CAPS names must have a page/_shared/_<name>.js fragment)` } : { code };
}

function walkJs(dir) {
  const out = [];
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    const p = join(dir, e.name);
    if (e.isDirectory()) out.push(...walkJs(p));
    else if (e.isFile() && e.name.endsWith('.js')) out.push(p);
  }
  return out.sort();
}

// One entry per unit to check: { label, code, ext }.
function collect() {
  const units = [];
  for (const file of walkJs(join(root, 'page'))) {
    const { code, error } = render(readFileSync(file, 'utf8'));
    units.push(error ? { label: relative(root, file), error } : { label: relative(root, file), code, ext: '.js' });
  }

  for (const file of walkJs(join(root, 'extension'))) {
    units.push({ label: relative(root, file), code: readFileSync(file, 'utf8'), ext: '.mjs' });
  }

  const htmlPath = join(root, 'public', 'index.html');
  const html = readFileSync(htmlPath, 'utf8');
  const scriptRe = /<script\b([^>]*)>([\s\S]*?)<\/script\s*>/gi;
  let m;
  let n = 0;
  while ((m = scriptRe.exec(html)) !== null) {
    const attrs = m[1];
    if (/\bsrc\s*=/.test(attrs)) continue; // external script: nothing inline to check
    const type = (attrs.match(/\btype\s*=\s*["']([^"']*)["']/) || [])[1] || '';
    if (type && !/(java|ecma)script|module/.test(type)) continue; // e.g. application/json data blocks
    n += 1;
    // Pad to the block's starting line so error line numbers match index.html.
    const startLine = html.slice(0, m.index + m[0].indexOf(m[2])).split('\n').length;
    const code = '\n'.repeat(startLine - 1) + m[2];
    units.push({ label: `public/index.html <script #${n}>`, code, ext: type === 'module' ? '.mjs' : '.js' });
  }
  if (n === 0) units.push({ label: 'public/index.html', error: 'no inline <script> block found' });
  return units;
}

// Version drift guard: extension/src/protocol.js carries a fallback
// literal for node tests; it must equal manifest.json or the hub's
// stale-extension banner lies about the installed build.
{
  const manifest = JSON.parse(readFileSync(join(root, 'extension', 'manifest.json'), 'utf8'));
  const proto = readFileSync(join(root, 'extension', 'src', 'protocol.js'), 'utf8');
  const fallback = proto.match(/getManifest\?\.\(\)\?\.version \|\| '([0-9.]+)'/)?.[1];
  if (fallback !== manifest.version) {
    console.error(`FAIL extension version drift: manifest.json ${manifest.version} vs protocol.js fallback ${fallback}`);
    process.exit(1);
  }
}

// Options page must show the runtime manifest version, never a literal.
{
  const optionsHtml = readFileSync(join(root, 'extension', 'options.html'), 'utf8');
  const optionsJs = readFileSync(join(root, 'extension', 'options.js'), 'utf8');
  if (!optionsHtml.includes('id="ext-version"') ||
      !optionsJs.includes("chrome.runtime.getManifest().version") ||
      /ext-version[\s\S]{0,120}['"]v?[0-9]+\.[0-9]+\.[0-9]+/.test(optionsJs)) {
    console.error('FAIL options version must come from chrome.runtime.getManifest().version');
    process.exit(1);
  }
}

const units = collect();
const tmp = mkdtempSync(join(tmpdir(), 'agent-bridge-check-js-'));
let failures = 0;
try {
  units.forEach((u, i) => {
    if (u.error) {
      failures += 1;
      console.error(`FAIL ${u.label}: ${u.error}`);
      return;
    }
    const file = join(tmp, `${i}${u.ext}`);
    writeFileSync(file, u.code);
    const r = spawnSync(process.execPath, ['--check', file], { encoding: 'utf8' });
    if (r.status !== 0) {
      failures += 1;
      // Point the report at the real file, not the temp copy.
      const detail = (r.stderr || r.stdout || '').split(file).join(u.label).trimEnd();
      console.error(`FAIL ${u.label}\n${detail}\n`);
    }
  });
} finally {
  rmSync(tmp, { recursive: true, force: true });
}

if (failures) {
  console.error(`check-js: ${failures} of ${units.length} script(s) failed`);
  process.exit(1);
}
console.log(`check-js: ${units.length} script(s) OK (page/**/*.js + extension/**/*.js + public/index.html inline)`);
