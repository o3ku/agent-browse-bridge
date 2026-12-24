import { hostOfHubUrl, hubUrlFromHostPort, parseHubUrl } from './src/protocol.js';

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
  // Changing the hub address disconnects from the old hub and clears the old
  // pairing (protocol §10): the token is only valid for the host:port it was
  // paired with and must never be hello-ed to a different host. The new
  // address gets a fresh pair_request for its console to confirm. Removing
  // the pairing before writing the new address keeps every intermediate
  // storage state token-free. Same address: pairing is kept.
  const stored = await chrome.storage.local.get(['hubUrl', 'token', 'pairedHost']);
  const pairedHost = stored.pairedHost || null; // no pairedHost = pre-binding token: re-pair too
  if (stored.token && pairedHost !== hostOfHubUrl(hubUrl)) {
    await chrome.storage.local.remove(['token', 'browserId', 'pairedHost']);
    errorBox.textContent = '地址已变更：已断开旧 hub 并清除旧配对，正在向新地址请求配对（在新 hub 控制台确认）';
  }
  await chrome.storage.local.set({ hubUrl, paused: false });
  setTimeout(refreshStatus, 600);
});

document.getElementById('repair').addEventListener('click', async () => {
  errorBox.textContent = '';
  // Drop the current token locally and ask the hub again; the console
  // confirms and issues a fresh token. The old token is NOT revoked by this:
  // it stays in the hub console's token list (and keeps the old node name
  // occupied, so the new card may suggest a -2 name) until revoked there.
  errorBox.textContent = '重新配对只清本地令牌：旧令牌仍在 hub 控制台令牌列表里占着旧节点名，不需要了请在那里吊销';
  await chrome.storage.local.remove(['token', 'browserId', 'pairedHost']);
  await chrome.storage.local.set({ paused: false });
  await chrome.runtime.sendMessage({ type: 'reconnect' }).catch(() => {});
  setTimeout(refreshStatus, 600);
});

document.getElementById('unpair').addEventListener('click', async () => {
  errorBox.textContent = '';
  await chrome.storage.local.remove(['token', 'browserId', 'pairedHost']);
  await chrome.storage.local.set({ paused: true });
  setTimeout(refreshStatus, 600);
});

load();
setInterval(refreshStatus, 2000);
