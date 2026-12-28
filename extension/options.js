import { addressOfHubUrl, hubUrlFromAddress, pairingKeyOfHubUrl } from './src/protocol.js';
import { API_PROBE_KEY, LOG_PANEL_KEY, LOG_STORAGE_KEY, LogBook } from './src/logbook.js';

const addressInput = document.getElementById('address');
// Runtime manifest version (April 2026-12-25): never hard-code it here,
// or the options page would lie after an unpacked-extension reload.
document.getElementById('ext-version').textContent = 'v' + chrome.runtime.getManifest().version;
const statusBox = document.getElementById('status');
const errorBox = document.getElementById('error');
const pairMsg = document.getElementById('pairmsg');
// Pairing progress line (April 2026-12-25): set immediately on click, then
// driven by the connection state/detail on each status poll — authorized,
// rejected and expired/timeout all replace the waiting text.
let pairPending = false;
function updatePairMsg(status) {
  if (!pairPending && status.state !== 'pairing') return;
  const detail = status.detail || '';
  if (status.state === 'pairing') {
    pairMsg.textContent = '已发送配对请求，等待 hub 授权：请在 hub 控制台主界面顶部（或设置 → 专用扩展）确认';
  } else if (status.state === 'connected') {
    pairMsg.textContent = '配对成功，已连接 hub';
    pairPending = false;
  } else if (/拒绝/.test(detail)) {
    pairMsg.textContent = '配对被拒绝：' + detail;
    pairPending = false;
  } else if (/过期|超时/.test(detail)) {
    pairMsg.textContent = '配对超时：' + detail;
    pairPending = false;
  } else if (pairPending) {
    pairMsg.textContent = '正在发送配对请求，等待 hub 授权…';
  }
}

const STATE_TEXT = {
  idle: '未连接',
  connecting: '连接中…',
  handshaking: '握手中…',
  pairing: '等待 hub 控制台确认配对',
  connected: '已连接',
  waiting: '等待重连',
  superseded: '已被同一浏览器的新连接取代',
  unpaired: '已断开配对',
};

function renderPausedDebuggerTabs(items) {
  const section = document.getElementById('debugger-paused');
  const list = document.getElementById('debugger-paused-list');
  list.replaceChildren();
  if (!Array.isArray(items) || items.length === 0) {
    section.hidden = true;
    return;
  }
  section.hidden = false;
  for (const item of items) {
    const row = document.createElement('div');
    row.className = 'paused-row';
    const label = document.createElement('span');
    label.className = 'paused-label';
    label.textContent = `tab ${item.tabId}${item.site ? ` · ${item.site}` : ''}`;
    const button = document.createElement('button');
    button.className = 'secondary';
    button.textContent = '恢复调试附着';
    button.addEventListener('click', async () => {
      button.disabled = true;
      try {
        const result = await chrome.runtime.sendMessage({ type: 'resumeDebuggerTab', tabId: item.tabId });
        if (result?.ok === false) errorBox.textContent = result.message || '恢复失败';
        await refreshStatus();
      } catch {
        errorBox.textContent = '恢复失败（service worker 未响应）';
        button.disabled = false;
      }
    });
    row.append(label, button);
    list.append(row);
  }
}

async function refreshStatus() {
  try {
    const [status, stored] = await Promise.all([
      chrome.runtime.sendMessage({ type: 'getStatus' }),
      chrome.storage.local.get(['browserId']),
    ]);
    const lines = [`状态：${STATE_TEXT[status.state] || status.state}`];
    if (stored.browserId) lines.push(`节点名：${stored.browserId}`);
    if (status.detail) lines.push(status.detail);
    if (status.welcome?.sites) {
      lines.push(
        status.welcome.sites.length
          ? `承担站点：${status.welcome.sites.join(', ')}`
          : '警告：hub 配置里没有站点使用这个节点名（检查 config.yaml 的 defaultBrowser / 站点@浏览器）',
      );
    }
    statusBox.textContent = lines.join('\n');
    renderPausedDebuggerTabs(status.pausedDebuggerTabs);
    updatePairMsg(status);
  } catch {
    statusBox.textContent = '状态：service worker 未响应（稍后重试）';
  }
}

async function load() {
  const stored = await chrome.storage.local.get(['hubUrl']);
  addressInput.value = addressOfHubUrl(stored.hubUrl);
  await refreshStatus();
}

async function saveAddress() {
  const pair = true;
  errorBox.textContent = '';
  pairPending = true; pairMsg.textContent = '正在发送配对请求，等待 hub 授权…';
  let hubUrl;
  try {
    hubUrl = hubUrlFromAddress(addressInput.value);
  } catch (e) {
    errorBox.textContent = e.message;
    return;
  }
  // Changing the hub address disconnects from the old hub and clears the old
  // pairing (protocol §10): the token is only valid for the
  // scheme://host:port it was paired with (ws<->wss on the same host:port
  // counts as a change) and must never be hello-ed elsewhere. Removing the
  // pairing before writing the new address keeps every intermediate storage
  // state token-free. Same address: pairing is kept. Saving alone never
  // connects an unpaired extension — only 配对/连接 sets pairRequested.
  const stored = await chrome.storage.local.get(['hubUrl', 'token', 'pairedHost']);
  const pairedHost = stored.pairedHost || null; // no pairedHost = pre-binding token: re-pair too
  if (stored.token && pairedHost !== pairingKeyOfHubUrl(hubUrl)) {
    await chrome.storage.local.remove(['token', 'browserId', 'pairedHost', 'pairRequested']);
    errorBox.textContent = '地址已变更：已断开旧 hub 并清除旧配对，正在向新地址请求配对（在新 hub 控制台确认）';
  }
  await chrome.storage.local.set({ hubUrl, paused: false, pairRequested: true });
  await chrome.runtime.sendMessage({ type: 'reconnect' }).catch(() => {});
  setTimeout(refreshStatus, 600);
}

document.getElementById('pair').addEventListener('click', saveAddress);
addressInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') saveAddress(); });

document.getElementById('unpair').addEventListener('click', async () => {
  errorBox.textContent = '';
  pairPending = false; pairMsg.textContent = '';
  await chrome.storage.local.remove(['token', 'browserId', 'pairedHost', 'pairRequested']);
  await chrome.storage.local.set({ paused: true });
  setTimeout(refreshStatus, 600);
});

// ---- diagnostic log panel (default hidden; toggle shows/hides only,
// recording is always on in the SW — see src/logbook.js) ----
const logToggle = document.getElementById('log-enabled');
const logPanel = document.getElementById('log-panel');
const logBox = document.getElementById('log-box');
const logFeedback = document.getElementById('log-feedback');
let logEntries = [];

function renderLog() {
  // Stick to the bottom only if the reader already is there; yanking the
  // scroll position on every live entry makes the panel unreadable
  // exactly while errors are streaming in.
  const nearBottom = logBox.scrollHeight - logBox.scrollTop - logBox.clientHeight < 40;
  logBox.replaceChildren();
  if (!logEntries.length) {
    const span = document.createElement('span');
    span.className = 'empty';
    span.textContent = '（暂无日志）';
    logBox.append(span);
    return;
  }
  for (const e of logEntries) {
    const line = document.createElement('div');
    if (e.level === 'warn' || e.level === 'error') line.className = e.level;
    const time = new Date(e.ts).toLocaleTimeString('zh-CN', { hour12: false });
    const repeat = e.count > 1 ? ` ×${e.count}` : '';
    // textContent only: log lines carry hub/page-derived strings.
    line.textContent = `${time} [${e.level}] [${e.category}] ${e.message}${repeat}`;
    logBox.append(line);
  }
  if (nearBottom) logBox.scrollTop = logBox.scrollHeight;
}

async function refreshLog() {
  try {
    const res = await chrome.runtime.sendMessage({ type: 'getLog' });
    logEntries = Array.isArray(res?.entries) ? res.entries : [];
  } catch {
    logEntries = [];
  }
  renderLog();
}

async function setLogPanelVisible(visible) {
  logPanel.hidden = !visible;
  if (visible) {
    await refreshLog();
    logBox.scrollTop = logBox.scrollHeight;
  }
}

logToggle.addEventListener('change', async () => {
  await chrome.storage.local.set({ [LOG_PANEL_KEY]: logToggle.checked });
  await setLogPanelVisible(logToggle.checked);
});

// Live updates while the panel is open: the SW persists every entry to
// storage.session (local fallback), so onChanged is the push channel.
chrome.storage.onChanged.addListener((changes, area) => {
  if (logPanel.hidden) return;
  if ((area === 'session' || area === 'local') && changes[LOG_STORAGE_KEY]) {
    logEntries = Array.isArray(changes[LOG_STORAGE_KEY].newValue)
      ? changes[LOG_STORAGE_KEY].newValue : [];
    renderLog();
  }
});

document.getElementById('log-clear').addEventListener('click', async () => {
  logFeedback.textContent = '';
  try {
    await chrome.runtime.sendMessage({ type: 'clearLog' });
    logEntries = [];
    renderLog();
    logFeedback.textContent = '已清空';
  } catch {
    logFeedback.textContent = '清空失败（service worker 未响应）';
  }
});

document.getElementById('log-copy').addEventListener('click', async () => {
  logFeedback.textContent = '';
  const text = LogBook.format(logEntries);
  try {
    await navigator.clipboard.writeText(text);
    logFeedback.textContent = `已复制 ${logEntries.length} 条`;
  } catch {
    // Clipboard API needs focus/permission in some engines; fall back to
    // a temporary textarea + execCommand.
    const area = document.createElement('textarea');
    area.value = text;
    document.body.append(area);
    area.select();
    const ok = document.execCommand('copy');
    area.remove();
    logFeedback.textContent = ok ? `已复制 ${logEntries.length} 条` : '复制失败，请手动选中日志复制';
  }
});

async function loadLogPanel() {
  const stored = await chrome.storage.local.get([LOG_PANEL_KEY]);
  logToggle.checked = !!stored[LOG_PANEL_KEY];
  await setLogPanelVisible(logToggle.checked);
}

// API probe toggle (default off; SW injects/stops the probe on change).
const probeToggle = document.getElementById('probe-enabled');
probeToggle.addEventListener('change', async () => {
  await chrome.storage.local.set({ [API_PROBE_KEY]: probeToggle.checked });
  if (probeToggle.checked && !logToggle.checked) {
    // Show the log panel so [api] lines are visible as they arrive.
    logToggle.checked = true;
    await chrome.storage.local.set({ [LOG_PANEL_KEY]: true });
    await setLogPanelVisible(true);
  }
});
async function loadProbeToggle() {
  const stored = await chrome.storage.local.get([API_PROBE_KEY]);
  probeToggle.checked = !!stored[API_PROBE_KEY];
}

load();
loadLogPanel();
loadProbeToggle();
setInterval(refreshStatus, 1000);
