import { hubUrlFromHostPort, parseHubUrl } from './src/protocol.js';

const hostInput = document.getElementById('host');
const portInput = document.getElementById('port');
const statusBox = document.getElementById('status');
const errorBox = document.getElementById('error');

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
  } catch {
    statusBox.textContent = '状态：service worker 未响应（稍后重试）';
  }
}

async function load() {
  const stored = await chrome.storage.local.get(['hubUrl']);
  const { host, port } = parseHubUrl(stored.hubUrl);
  hostInput.value = host;
  portInput.value = port;
  await refreshStatus();
}

document.getElementById('save').addEventListener('click', async () => {
  errorBox.textContent = '';
  let hubUrl;
  try {
    hubUrl = hubUrlFromHostPort(hostInput.value, portInput.value);
  } catch (e) {
    errorBox.textContent = e.message;
    return;
  }
  // storage.onChanged in the service worker reconnects to the new address;
  // a paired token is kept (same hub, new address), an unpaired extension
  // sends its pair_request there instead.
  await chrome.storage.local.set({ hubUrl, paused: false });
  setTimeout(refreshStatus, 600);
});

document.getElementById('repair').addEventListener('click', async () => {
  errorBox.textContent = '';
  // Drop the current token locally and ask the hub again; the console
  // confirms and issues a fresh token (the old one stays revocable there).
  await chrome.storage.local.remove(['token', 'browserId']);
  await chrome.storage.local.set({ paused: false });
  await chrome.runtime.sendMessage({ type: 'reconnect' }).catch(() => {});
  setTimeout(refreshStatus, 600);
});

document.getElementById('unpair').addEventListener('click', async () => {
  errorBox.textContent = '';
  await chrome.storage.local.remove(['token', 'browserId']);
  await chrome.storage.local.set({ paused: true });
  setTimeout(refreshStatus, 600);
});

load();
setInterval(refreshStatus, 2000);
