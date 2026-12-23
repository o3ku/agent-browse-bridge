// Thin chrome.* adapter: the only module (besides background/options glue)
// that touches extension APIs, so tabs.js/connection.js stay node-testable.

export function createChromeAdapter() {
  return {
    async listTabs() {
      return chrome.tabs.query({});
    },
    async getTab(id) {
      try {
        return await chrome.tabs.get(id);
      } catch {
        return null;
      }
    },
    async createTab({ url, active }) {
      return chrome.tabs.create({ url, active });
    },
    async updateTab(id, props) {
      return chrome.tabs.update(id, props);
    },
    async removeTab(id) {
      return chrome.tabs.remove(id);
    },
    async reloadTab(id) {
      return chrome.tabs.reload(id);
    },
    async restoreWindow(windowId) {
      if (windowId == null) return;
      try {
        await chrome.windows.update(windowId, { state: 'normal' });
      } catch {
        // Window may already be normal/gone; require_layout re-checks size.
      }
    },
    // MAIN-world eval (protocol §4): indirect eval in page scope, returned
    // promises awaited by the async wrapper, undefined normalized by caller.
    async executeScript(tabId, expression) {
      const results = await chrome.scripting.executeScript({
        target: { tabId },
        world: 'MAIN',
        func: async (expr) => {
          const value = await (0, eval)(expr);
          return value === undefined ? null : value;
        },
        args: [expression],
      });
      return results?.[0]?.result;
    },
    // Resolve with the committed URL on onCommitted/onHistoryStateUpdated
    // (frame 0), or null after the soft timeout (protocol §4 navigate).
    waitNavigation(tabId, timeoutMs) {
      return new Promise((resolve) => {
        let done = false;
        const finish = (url) => {
          if (done) return;
          done = true;
          clearTimeout(timer);
          chrome.webNavigation.onCommitted.removeListener(onCommitted);
          chrome.webNavigation.onHistoryStateUpdated.removeListener(onHistory);
          resolve(url);
        };
        const onCommitted = (details) => {
          if (details.tabId === tabId && details.frameId === 0) finish(details.url);
        };
        const onHistory = (details) => {
          if (details.tabId === tabId && details.frameId === 0) finish(details.url);
        };
        const timer = setTimeout(() => finish(null), timeoutMs);
        chrome.webNavigation.onCommitted.addListener(onCommitted);
        chrome.webNavigation.onHistoryStateUpdated.addListener(onHistory);
      });
    },
    async sessionGet(key) {
      const out = await chrome.storage.session.get(key);
      return out?.[key];
    },
    async sessionSet(key, value) {
      await chrome.storage.session.set({ [key]: value });
    },
  };
}
