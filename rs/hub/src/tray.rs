//! Notification-area (tray) icon for the supervisor, Win32 only, no crates: a hidden window that owns a
//! NOTIFYICONDATA and a popup menu. The icon's tooltip mirrors the hub's state; the menu opens the console,
//! restarts the hub, or quits. Everything that needs hub state goes through the shared `TrayState` the supervisor
//! refreshes on every health tick (so the tray never talks to the hub itself).
#[cfg(windows)]
use crate::supervisor::{human_secs, TraySnapshot, TRAY};

const WM_APP_TRAY: u32 = 0x8000 + 1; // clicked the icon
const WM_APP_RESTART: u32 = 0x8000 + 2; // supervisor asks us to update tooltip/state
const CMD_OPEN: u32 = 1;
const CMD_COPY_URL: u32 = 2;
const CMD_QUIT: u32 = 3;

/// Start the tray thread once (idempotent).
pub fn spawn() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| { #[cfg(windows)] { std::thread::Builder::new().name("tray".into()).spawn(|| unsafe { run() }).ok(); } });
}

#[cfg(windows)]
mod win {
    #[link(name = "user32")]
    extern "system" {
        pub fn RegisterClassExW(wc: *const WNDCLASSEXW) -> u16;
        pub fn CreateWindowExW(ex: u32, cls: *const u16, name: *const u16, style: u32, x: i32, y: i32, w: i32, h: i32, parent: *mut core::ffi::c_void, menu: *mut core::ffi::c_void, inst: *mut core::ffi::c_void, param: *mut core::ffi::c_void) -> *mut core::ffi::c_void;
        pub fn DefWindowProcW(hwnd: *mut core::ffi::c_void, msg: u32, w: usize, l: isize) -> isize;
        pub fn GetMessageW(msg: *mut MSG, hwnd: *mut core::ffi::c_void, min: u32, max: u32) -> i32;
        pub fn PeekMessageW(msg: *mut MSG, hwnd: *mut core::ffi::c_void, min: u32, max: u32, remove: u32) -> i32;
        pub fn TranslateMessage(msg: *const MSG) -> i32;
        pub fn DispatchMessageW(msg: *const MSG) -> isize;
        pub fn PostMessageW(hwnd: *mut core::ffi::c_void, msg: u32, w: usize, l: isize) -> i32;
        pub fn DestroyWindow(hwnd: *mut core::ffi::c_void) -> i32;
        pub fn LoadIconW(inst: *mut core::ffi::c_void, name: *const u16) -> *mut core::ffi::c_void;
        pub fn CreateIconFromResourceEx(presbits: *const u8, dwResSize: u32, fIcon: i32, dwVer: u32, cxDesired: i32, cyDesired: i32, flags: u32) -> *mut core::ffi::c_void;
        pub fn LoadCursorW(inst: *mut core::ffi::c_void, name: *const u16) -> *mut core::ffi::c_void;
        pub fn GetSystemMetrics(n: i32) -> i32;
        pub fn SetForegroundWindow(hwnd: *mut core::ffi::c_void) -> i32;
        pub fn GetCursorPos(pt: *mut POINT) -> i32;
        pub fn Shell_NotifyIconW(msg: u32, data: *mut NOTIFYICONDATAW) -> i32;
        pub fn CreatePopupMenu() -> *mut core::ffi::c_void;
        pub fn AppendMenuW(menu: *mut core::ffi::c_void, flags: u32, id: usize, text: *const u16) -> i32;
        pub fn TrackPopupMenu(menu: *mut core::ffi::c_void, flags: u32, x: i32, y: i32, reserved: i32, hwnd: *mut core::ffi::c_void, rect: *const RECT) -> i32;
        pub fn DestroyMenu(menu: *mut core::ffi::c_void) -> i32;
        pub fn OpenClipboard(hwnd: *mut core::ffi::c_void) -> i32;
        pub fn EmptyClipboard() -> i32;
        pub fn SetClipboardData(format: u32, mem: *mut core::ffi::c_void) -> *mut core::ffi::c_void;
        pub fn CloseClipboard() -> i32;
    }
    #[link(name = "shell32")]
    extern "system" {
        pub fn ShellExecuteW(hwnd: *mut core::ffi::c_void, op: *const u16, file: *const u16, params: *const u16, dir: *const u16, show: i32) -> *mut core::ffi::c_void;
    }
    #[link(name = "kernel32")]
    extern "system" {
        pub fn GetModuleHandleW(name: *const u16) -> *mut core::ffi::c_void;
        pub fn GlobalAlloc(flags: u32, bytes: usize) -> *mut core::ffi::c_void;
        pub fn GlobalLock(mem: *mut core::ffi::c_void) -> *mut core::ffi::c_void;
        pub fn GlobalUnlock(mem: *mut core::ffi::c_void) -> i32;
        pub fn GlobalFree(mem: *mut core::ffi::c_void) -> *mut core::ffi::c_void;
    }

    #[repr(C)] pub struct WNDCLASSEXW { pub cbSize: u32, pub style: u32, pub lpfnWndProc: Option<unsafe extern "system" fn(*mut core::ffi::c_void, u32, usize, isize) -> isize>, pub cbClsExtra: i32, pub cbWndExtra: i32, pub hInstance: *mut core::ffi::c_void, pub hIcon: *mut core::ffi::c_void, pub hCursor: *mut core::ffi::c_void, pub hbrBackground: *mut core::ffi::c_void, pub lpszMenuName: *const u16, pub lpszClassName: *const u16, pub hIconSm: *mut core::ffi::c_void }
    #[repr(C)] #[derive(Clone, Copy)] pub struct NOTIFYICONDATAW { pub cbSize: u32, pub hWnd: *mut core::ffi::c_void, pub uID: u32, pub uFlags: u32, pub uCallbackMessage: u32, pub hIcon: *mut core::ffi::c_void, pub szTip: [u16; 128], pub dwState: u32, pub dwStateMask: u32, pub szInfo: [u16; 256], pub union: u32, pub szInfoTitle: [u16; 64], pub dwInfoFlags: u32, pub guidItem: [u8; 16], pub hBalloonIcon: *mut core::ffi::c_void }
    #[repr(C)] pub struct MSG { pub hwnd: *mut core::ffi::c_void, pub message: u32, pub wParam: usize, pub lParam: isize, pub time: u32, pub pt: POINT, pub lPrivate: u32 }
    #[repr(C)] pub struct POINT { pub x: i32, pub y: i32 }
    #[repr(C)] pub struct RECT { pub left: i32, pub top: i32, pub right: i32, pub bottom: i32 }

    pub const NIM_ADD: u32 = 0; pub const NIM_MODIFY: u32 = 1; pub const NIM_DELETE: u32 = 2;
    pub const NIF_MESSAGE: u32 = 1; pub const NIF_ICON: u32 = 2; pub const NIF_TIP: u32 = 4; pub const NIF_INFO: u32 = 0x10;
    pub const MF_STRING: u32 = 0; pub const MF_GRAYED: u32 = 3; pub const TPM_RIGHTBUTTON: u32 = 2; pub const TPM_RETURNCMD: u32 = 0x100; pub const TPM_NONOTIFY: u32 = 0x80;
    pub const WM_DESTROY: u32 = 2; pub const WM_LBUTTONUP: u32 = 0x202; pub const WM_RBUTTONUP: u32 = 0x205; pub const WM_USER: u32 = 0x400;
    pub const IDI_APPLICATION: *const u16 = 32512 as *const u16; pub const IDC_ARROW: *const u16 = 32512 as *const u16;

    pub fn wide(s: &str) -> Vec<u16> { s.encode_utf16().chain(std::iter::once(0)).collect() }
    pub fn copy_into(dst: &mut [u16], s: &str) { let src: Vec<u16> = s.encode_utf16().collect(); let n = src.len().min(dst.len() - 1); dst[..n].copy_from_slice(&src[..n]); dst[n] = 0; }
}

#[cfg(windows)]
unsafe fn run() {
    use win::*;
    let inst = GetModuleHandleW(std::ptr::null());
    let cls = wide("agent-bridge-tray");
    let wc = WNDCLASSEXW { cbSize: std::mem::size_of::<WNDCLASSEXW>() as u32, style: 0, lpfnWndProc: Some(wndproc), cbClsExtra: 0, cbWndExtra: 0, hInstance: inst, hIcon: LoadIconW(inst, IDI_APPLICATION), hCursor: LoadCursorW(inst, IDC_ARROW), hbrBackground: std::ptr::null_mut(), lpszMenuName: std::ptr::null(), lpszClassName: cls.as_ptr(), hIconSm: std::ptr::null_mut() };
    RegisterClassExW(&wc);
    // Off-screen but WS_VISIBLE: SetForegroundWindow (needed for the popup menu to stay open) fails on a hidden window.
    const WS_VISIBLE: u32 = 0x10000000; const WS_POPUP: u32 = 0x80000000;
    // WS_EX_TOOLWINDOW: a tool window never gets a taskbar button and never shows in Alt+Tab — the tray icon is
    // the ONLY presence this process has. (Without it the off-screen popup showed up as a taskbar button whose
    // "close" destroyed the window and, with it, the icon.)
    const WS_EX_TOOLWINDOW: u32 = 0x80;
    let hwnd = CreateWindowExW(WS_EX_TOOLWINDOW, cls.as_ptr(), wide("agent-bridge").as_ptr(), WS_POPUP | WS_VISIBLE, -32000, -32000, 1, 1, std::ptr::null_mut(), std::ptr::null_mut(), inst, std::ptr::null_mut());
    if hwnd.is_null() { eprintln!("tray: CreateWindow failed"); return; }
    HWND.with(|h| *h.borrow_mut() = Some(hwnd));
    let icon = load_icon().unwrap_or_else(|| LoadIconW(inst, IDI_APPLICATION));
    let mut ni = NOTIFYICONDATAW { cbSize: std::mem::size_of::<NOTIFYICONDATAW>() as u32, hWnd: hwnd, uID: 1, uFlags: NIF_MESSAGE | NIF_ICON | NIF_TIP, uCallbackMessage: WM_APP_TRAY, hIcon: icon, szTip: [0; 128], dwState: 0, dwStateMask: 0, szInfo: [0; 256], union: 0, szInfoTitle: [0; 64], dwInfoFlags: 0, guidItem: [0; 16], hBalloonIcon: std::ptr::null_mut() };
    copy_into(&mut ni.szTip, &tooltip(&TRAY.snapshot()));
    Shell_NotifyIconW(NIM_ADD, &mut ni);
    NID.with(|n| *n.borrow_mut() = Some(ni));

    // Peek with a timeout so the loop ends when the supervisor stops (GetMessage would block forever).
    const PM_REMOVE: u32 = 1;
    let mut msg = MSG { hwnd: std::ptr::null_mut(), message: 0, wParam: 0, lParam: 0, time: 0, pt: POINT { x: 0, y: 0 }, lPrivate: 0 };
    loop {
        while PeekMessageW(&mut msg, std::ptr::null_mut(), 0, 0, PM_REMOVE) > 0 {
            TranslateMessage(&msg);
            DispatchMessageW(&msg);
        }
        if crate::supervisor::is_stopping() { break; }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    // removing the icon on exit
    NID.with(|n| { if let Some(ni) = n.borrow_mut().as_mut() { Shell_NotifyIconW(NIM_DELETE, ni); } });
}

#[cfg(windows)]
thread_local! { static HWND: std::cell::RefCell<Option<*mut core::ffi::c_void>> = const { std::cell::RefCell::new(None) }; static NID: std::cell::RefCell<Option<win::NOTIFYICONDATAW>> = const { std::cell::RefCell::new(None) }; }

#[cfg(windows)]
fn tooltip(s: &TraySnapshot) -> String {
    let hub = if s.hub_up { format!("hub up {}", human_secs(s.hub_uptime)) } else { "hub DOWN".to_string() };
    let relay = if s.relay_up { "relay ok" } else { "relay DOWN" };
    format!("agent-bridge {} · {} · {}", s.version, hub, relay)
}

#[cfg(windows)]
unsafe extern "system" fn wndproc(hwnd: *mut core::ffi::c_void, msg: u32, w: usize, l: isize) -> isize {
    use win::*;
    match msg {
        WM_APP_TRAY => {
            // Classic (version 0) notifications: wParam = icon id, lParam = mouse message. Left click opens the
            // console; right click (or WM_CONTEXTMENU from a version-4 shell) opens the menu. Accept down AND up:
            // the Win11 overflow flyout re-dispatches a right click as WM_LBUTTONDOWN.
            let m = l as u32;
            const WM_LBUTTONDOWN: u32 = 0x200; const WM_RBUTTONDOWN: u32 = 0x204; const WM_CONTEXTMENU: u32 = 0x7B;
            // Act on button UP only (the Win11 flyout emits DOWN/UP/DOWN per click — acting on DOWN opened the
            // console three times per click), and never twice within 400 ms.
            if m == WM_LBUTTONUP { if debounce() { open_console(); } return 0; }
            match m {
                WM_RBUTTONUP | WM_CONTEXTMENU => {
                    // (a match GUARD would run debounce() for every non-matching message too, burning the token before the real one)
                    if !debounce() { return 0; }
                    crate::supervisor::tray_log("menu");
                    let s = TRAY.snapshot();
                    let menu = CreatePopupMenu();
                    let ver = format!("agent-bridge {}", s.version);
                    let hubline = if s.hub_up { format!("hub: up {}", human_secs(s.hub_uptime)) } else { "hub: DOWN".to_string() };
                    let relayline = if s.relay_up { "relay: ok".to_string() } else { "relay: DOWN".to_string() };
                    AppendMenuW(menu, MF_STRING | MF_GRAYED, 0, wide(&ver).as_ptr());
                    AppendMenuW(menu, MF_STRING | MF_GRAYED, 0, wide(&hubline).as_ptr());
                    AppendMenuW(menu, MF_STRING | MF_GRAYED, 0, wide(&relayline).as_ptr());
                    AppendMenuW(menu, MF_STRING, 0, wide("—").as_ptr()); // separator-ish
                    AppendMenuW(menu, MF_STRING, CMD_OPEN as usize, wide("打开").as_ptr());
                    AppendMenuW(menu, MF_STRING, CMD_COPY_URL as usize, wide("复制 Dashboard URL").as_ptr());
                    AppendMenuW(menu, MF_STRING, CMD_QUIT as usize, wide("退出").as_ptr());
                    let mut pt = POINT { x: 0, y: 0 };
                    GetCursorPos(&mut pt);
                    // The owner must be the FOREGROUND window before TrackPopupMenu, or the menu closes at once (and
                    // the next click elsewhere is swallowed); followed by WM_NULL per the Shell_NotifyIcon docs.
                    SetForegroundWindow(hwnd);
                    // TPM_NONOTIFY so the choice comes back as the return value, not a WM_COMMAND we would have to route.
                    let cmd = TrackPopupMenu(menu, TPM_RIGHTBUTTON | TPM_RETURNCMD | TPM_NONOTIFY, pt.x, pt.y, 0, hwnd, std::ptr::null()) as u32;
                    DestroyMenu(menu);
                    PostMessageW(hwnd, 0 /*WM_NULL*/, 0, 0);
                    match cmd {
                        CMD_OPEN => open_console(),
                        CMD_COPY_URL => copy_console_url(hwnd),
                        CMD_QUIT => crate::supervisor::request_stop(),
                        _ => {}
                    }
                }
                _ => {}
            }
            0
        }
        WM_APP_RESTART => { refresh(); 0 }
        // Not user-closable: a taskbar "close" or Alt+F4 used to end the message loop and the icon vanished while the
        // process kept running. The icon lives exactly as long as the supervisor: the loop below exits on STOPPING.
        0x10 /*WM_CLOSE*/ | WM_DESTROY => 0,
        _ => DefWindowProcW(hwnd, msg, w, l),
    }
}

/// The bridge mark from assets/agent-bridge.ico (embedded with include_bytes!), decoded by the shell into an HICON
/// at the tray's size; None if the bytes are not an icon (then the generic application icon is used).
/// The largest image entry of an .ico (directory of entries), as (width, bytes of that one image).
fn largest_icon_entry(ico: &[u8]) -> Option<(u32, &[u8])> {
    if ico.len() < 6 || ico[2] != 1 || ico[3] != 0 { return None; } // not an icon directory
    let n = u16::from_le_bytes([ico[4], ico[5]]) as usize;
    let mut best: Option<(u32, &[u8])> = None;
    for i in 0..n {
        let e = 6 + i * 16;
        let w = *ico.get(e)? as u32; let h = *ico.get(e + 1)? as u32;
        let size = u32::from_le_bytes([*ico.get(e + 8)?, *ico.get(e + 9)?, *ico.get(e + 10)?, *ico.get(e + 11)?]);
        let off = u32::from_le_bytes([*ico.get(e + 12)?, *ico.get(e + 13)?, *ico.get(e + 14)?, *ico.get(e + 15)?]) as usize;
        let dim = if w == 0 { 256 } else { w } * if h == 0 { 256 } else { h };
        let slice = ico.get(off..off + size as usize)?;
        if best.map(|(d, _)| dim > d).unwrap_or(true) { best = Some((dim, slice)); }
    }
    best
}

#[cfg(windows)]
fn load_icon() -> Option<*mut core::ffi::c_void> {
    const ICO: &[u8] = include_bytes!("../assets/agent-bridge.ico");
    let (_, bits) = largest_icon_entry(ICO)?;
    let h = unsafe { win::CreateIconFromResourceEx(bits.as_ptr(), bits.len() as u32, 1, 0x00030000, 0, 0, 0) };
    if h.is_null() { None } else { Some(h) }
}

thread_local! { static LAST_ACT: std::cell::Cell<std::time::Instant> = std::cell::Cell::new(std::time::Instant::now()); }
/// True if at least 400 ms passed since the last tray action (one click = one action).
#[cfg(windows)]
fn debounce() -> bool {
    let now = std::time::Instant::now();
    if now.duration_since(LAST_ACT.with(|l| l.get())).as_millis() < 400 { return false; }
    LAST_ACT.with(|l| l.set(now)); true
}

/// Open the console in the default browser. ShellExecute can block for seconds while the shell hands off to the
/// browser, so it never runs on the tray thread (which must keep pumping messages).
#[cfg(windows)]
fn open_console() {
    let url = TRAY.console_url();
    crate::supervisor::tray_log("open console");
    std::thread::spawn(move || unsafe { win::ShellExecuteW(std::ptr::null_mut(), win::wide("open").as_ptr(), win::wide(&url).as_ptr(), std::ptr::null(), std::ptr::null(), 1); });
}

/// Copy the dashboard URL (with token fragment, same as open_console) to the clipboard as CF_UNICODETEXT.
#[cfg(windows)]
fn copy_console_url(hwnd: *mut core::ffi::c_void) {
    let url = TRAY.console_url();
    if url.is_empty() { return; }
    crate::supervisor::tray_log("copy dashboard url");
    unsafe {
        let wide_url = win::wide(&url);
        let bytes = wide_url.len() * 2;
        let mem = win::GlobalAlloc(0x0002 /*GMEM_MOVEABLE*/, bytes);
        if mem.is_null() { return; }
        let dst = win::GlobalLock(mem) as *mut u16;
        if dst.is_null() { win::GlobalFree(mem); return; }
        std::ptr::copy_nonoverlapping(wide_url.as_ptr(), dst, wide_url.len());
        win::GlobalUnlock(mem);
        if win::OpenClipboard(hwnd) == 0 { win::GlobalFree(mem); return; }
        win::EmptyClipboard();
        // On success the system owns `mem`; only free it when SetClipboardData fails.
        if win::SetClipboardData(13 /*CF_UNICODETEXT*/, mem).is_null() { win::GlobalFree(mem); }
        win::CloseClipboard();
    }
}

#[cfg(windows)]
pub fn refresh() {
    use win::*;
    NID.with(|n| { if let Some(ni) = n.borrow_mut().as_mut() { copy_into(&mut ni.szTip, &tooltip(&TRAY.snapshot())); let ok = unsafe { Shell_NotifyIconW(NIM_MODIFY, ni) } != 0; if !ok { eprintln!("tray: NIM_MODIFY failed"); } } });
}

#[cfg(not(windows))]
pub fn refresh() {}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn embedded_ico_parses_and_is_our_mark() {
        const ICO: &[u8] = include_bytes!("../assets/agent-bridge.ico");
        let (dim, bits) = largest_icon_entry(ICO).expect("ico directory");
        assert_eq!(dim, 256 * 256, "largest entry should be 256x256");
        // The 256 entry is PNG-encoded: the signature must be there, and it must be a real image, not a stub.
        assert!(bits.starts_with(&[0x89, b'P', b'N', b'G']), "largest entry is not PNG");
        assert!(bits.len() > 2000, "256px entry suspiciously small");
    }
}
