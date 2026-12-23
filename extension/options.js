import { parsePairLink, validBrowserId } from './src/protocol.js';

const pairInput = document.getElementById('pair');
const browserIdInput = document.getElementById('browserId');
const statusBox = document.getElementById('status');
const errorBox = document.getElementById('error');

const STATE_TEXT = {
  idle: '未连接',
  connecting: '连接中…',
  handshaking: '握手中…',
  connected: '已连接',
  waiting: '等待重连',
  unauthorized: '令牌无效，请重新配对',
  superseded: '已被同一浏览器的新连接取代',
  unpaired: '尚未配对',
};

async function refreshStatus() {
  try {
    const status = await chrome.runtime.sendMessage({ type: 'getStatus' });
    const lines = [`状态：${STATE_TEXT[status.state] || status.state}`];
    if (status.detail) lines.push(status.detail);
    if (status.welcome?.sites) {
      lines.push(
        status.welcome.sites.length
          ? `承担站点：${status.welcome.sites.join(', ')}`
          : '警告：hub 配置里没有站点使用这个浏览器标签',
      );
    }
    statusBox.textContent = lines.join('\n');
  } catch {
    statusBox.textContent = '状态：service worker 未响应（稍后重试）';
  }
}

async function load() {
  const stored = await chrome.storage.local.get(['browserId', 'token']);
  browserIdInput.value = stored.browserId || '';
  if (stored.token) pairInput.placeholder = '已配对（粘贴新链接可更换密钥）';
  await refreshStatus();
}

document.getElementById('save').addEventListener('click', async () => {
  errorBox.textContent = '';
  const browserId = browserIdInput.value.trim();
  if (!validBrowserId(browserId)) {
    errorBox.textContent = '浏览器标签只能含字母、数字、点、下划线、连字符，且以字母或数字开头。';
    return;
  }
  const update = { browserId };
  const pairText = pairInput.value.trim();
  if (pairText) {
    try {
      const { hubUrl, token } = parsePairLink(pairText);
      update.hubUrl = hubUrl;
      update.token = token;
    } catch (e) {
      errorBox.textContent = e.message;
      return;
    }
  } else {
    const stored = await chrome.storage.local.get(['token']);
    if (!stored.token) {
      errorBox.textContent = '请粘贴 hub 控制台生成的配对链接。';
      return;
    }
  }
  await chrome.storage.local.set(update);
  pairInput.value = '';
  pairInput.placeholder = '已配对（粘贴新链接可更换密钥）';
  // storage.onChanged in the service worker reconnects with the new config.
  setTimeout(refreshStatus, 600);
});

document.getElementById('reconnect').addEventListener('click', async () => {
  await chrome.runtime.sendMessage({ type: 'reconnect' }).catch(() => {});
  await refreshStatus();
});

load();
setInterval(refreshStatus, 2000);
