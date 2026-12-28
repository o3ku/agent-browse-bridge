//! Scripted loopback driver only: exercise the adapter paths, not just the log formatter.
use super::*;
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Default)]
struct Trace {
    lines: Mutex<Vec<String>>,
    calls: Mutex<Vec<String>>,
    terminal: Notify,
}

impl Trace {
    async fn check(&self, labels: &str, result: &str, calls: &[&str]) {
        tokio::time::timeout(Duration::from_secs(3), self.terminal.notified()).await.expect("missing reload terminal");
        let lines = self.lines.lock();
        assert!(lines.iter().all(|line| !line.contains("s2-secret")), "driver/page payload leaked");
        let reloads: Vec<_> = lines.iter().filter(|line| line.starts_with("op=page_reload ")).collect();
        assert_eq!(reloads.len(), 2, "{lines:?}");
        assert_eq!(reloads[0], &format!("op=page_reload {labels} result=start"));
        let prefix = format!("op=page_reload {labels} result={result} ms=");
        assert!(reloads[1].strip_prefix(&prefix).is_some_and(|ms| ms.parse::<u128>().is_ok()), "{lines:?}");
        assert_eq!(self.calls.lock().as_slice(), calls);
    }
}

async fn fixture(site: &str, replies: Vec<Value>) -> (AdapterContext, Arc<Trace>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let trace = Arc::new(Trace::default());
    let server = trace.clone();
    tokio::spawn(async move {
        for reply in replies {
            let (stream, _) = listener.accept().await.unwrap();
            let handler = service_fn(|req: Request<Incoming>| async {
                let body = req.into_body().collect().await?.to_bytes();
                let call: Value = serde_json::from_slice(&body).unwrap();
                let name = if call["arguments"]["reload"] == true { "reload" } else { call["name"].as_str().unwrap() };
                server.calls.lock().push(name.to_string());
                Ok::<_, hyper::Error>(Response::new(Full::new(bytes::Bytes::from(reply.to_string()))))
            });
            http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(stream), handler).await.unwrap();
        }
    });
    let browse = crate::browse::Browse::new(format!("http://{addr}"), String::new(), None, false, Arc::new(|_| {}));
    browse.register_browser("test-tab", Some("unit".into()));
    let sink = trace.clone();
    let ctx = AdapterContext {
        bus: None, browse: Arc::new(browse), group: "g".into(), browser: None, site: site.into(), tab_id: "test-tab".into(),
        pages: crate::pages::Pages::load(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../page")).unwrap(),
        log: Arc::new(move |line| {
            let terminal = line.starts_with("op=page_reload ") && !line.contains("result=start");
            sink.lines.lock().push(line);
            if terminal { sink.terminal.notify_one(); }
        }),
    };
    (ctx, trace)
}

#[tokio::test]
async fn attempts_exhausted_poll_returns_stale_and_logs_background_issue() {
    let (ctx, trace) = fixture("muse@unit", vec![
        json!({"structuredContent":{"error":"gateway reconnect attempts exhausted"}}),
        json!({"structuredContent":{"url":"https://test.invalid/?token=s2-secret"}}),
    ]).await;
    let v = MuseAdapter::concrete(ctx).api_poll(json!({"op":"ping"})).await.unwrap();
    assert_eq!(v["stale"], true);
    trace.check("site=muse@unit muse_op=ping reason=attempts_exhausted background=true", "issued", &["eval", "reload"]).await;
}

#[tokio::test]
async fn attempts_exhausted_user_reload_failure_does_not_log_payload_or_resend() {
    let (ctx, trace) = fixture("muse", vec![
        json!({"structuredContent":{"error":"gateway reconnect attempts exhausted"}}),
        json!({"error":"tab_gone: s2-secret"}),
    ]).await;
    let err = MuseAdapter::concrete(ctx).api_write(json!({"op":"send", "text":"s2-secret"})).await.unwrap_err();
    assert!(err.to_string().contains("未自动重试"));
    trace.check("site=muse muse_op=send reason=attempts_exhausted background=false", "failed", &["eval", "reload"]).await;
}

#[tokio::test]
async fn exhausted_client_verifies_gateway_before_retrying_the_read() {
    let (ctx, trace) = fixture("muse", vec![
        json!({"structuredContent":{"error":"gateway reconnect attempts exhausted"}}),
        json!({"structuredContent":{}}),
        json!({"structuredContent":{"connected":false}}),
        json!({"structuredContent":{"connected":true}}),
        json!({"structuredContent":{"sessions":[{"id":"test"}]}}),
    ]).await;
    let result = MuseAdapter::concrete(ctx).api(json!({"op":"list"})).await.unwrap();
    assert_eq!(result["sessions"][0]["id"], "test");
    trace.check("site=muse muse_op=list reason=attempts_exhausted background=false", "issued",
        &["eval", "reload", "eval", "eval", "eval"]).await;
}
#[tokio::test]
async fn fast_path_polls_after_reload_timeout_without_logging_ok_or_resending() {
    let (ctx, trace) = fixture("muse", vec![
        json!({"structuredContent":{"connected":false,"connectionState":"error"}}),
        json!({"error":"timeout: s2-secret"}),
        json!({"structuredContent":{"connected":true}}),
    ]).await;
    let result = MuseAdapter::concrete(ctx).user_gateway_fast_path(&json!({"op":"send"}), 8_000, false, "connectionState=error").await;
    assert!(result.unwrap().unwrap_err().to_string().contains("未自动重试"));
    trace.check("site=muse muse_op=send reason=user_gateway_down", "timeout", &["eval", "reload", "eval"]).await;
}

#[tokio::test]
async fn fast_path_uses_gateway_readiness_directly_and_retries_only_the_read() {
    let (ctx, trace) = fixture("muse", vec![
        json!({"structuredContent":{"error":"connectionState=error"}}),
        json!({"structuredContent":{"connected":false,"connectionState":"error"}}),
        json!({"structuredContent":{}}),
        json!({"structuredContent":{"connected":true}}),
        json!({"structuredContent":{"sessions":[{"id":"test"}]}}),
    ]).await;
    let result = MuseAdapter::concrete(ctx).api(json!({"op":"list"})).await.unwrap();
    assert_eq!(result["sessions"][0]["id"], "test");
    trace.check("site=muse muse_op=list reason=user_gateway_down", "issued",
        &["eval", "eval", "reload", "eval", "eval"]).await;
}

#[tokio::test]
async fn paused_or_visible_tab_aborts_the_fast_path_without_more_probes() {
    for reason in ["debugger_paused", "tab_active"] {
        let (ctx, trace) = fixture("muse", vec![
            json!({"structuredContent":{"connected":false,"connectionState":"error"}}),
            json!({"error":format!("{reason}: s2-secret")}),
        ]).await;
        let err = MuseAdapter::concrete(ctx).user_gateway_fast_path(&json!({"op":"list"}), 8_000, false, "connectionState=error").await.unwrap().unwrap_err();
        assert_eq!(crate::browse::error_code(&err).as_deref(), Some(reason));
        trace.check("site=muse muse_op=list reason=user_gateway_down", reason, &["eval", "reload"]).await;
    }
}

#[tokio::test]
async fn error_page_background_wait_keeps_the_hark_op_and_single_flight() {
    let (ctx, trace) = fixture("hark@unit", vec![
        json!({"structuredContent":{}}), json!({"structuredContent":"complete:true:s2-secret"}),
    ]).await;
    let heal = Arc::new(crate::heal::HealState::new());
    assert!(heal.spawn_error_page_reload(&ctx, "status"));
    assert!(!heal.spawn_error_page_reload(&ctx, "ping"));
    trace.check("site=hark@unit hark_op=status reason=error_page background=true", "ready", &["reload", "eval"]).await;
}

#[tokio::test]
async fn document_timeout_does_not_probe_or_report_ready() {
    let (ctx, trace) = fixture("hark", vec![
        json!({"structuredContent":{}}), json!({"structuredContent":"loading:false:s2-secret"}),
    ]).await;
    let reload = PageReload::start(&ctx, "ping", "eval_timeout_streak", " trigger_count=3");
    assert!(reload.reload_and_probe(0, async { panic!("probe before readiness") }).await.is_err());
    trace.check("site=hark hark_op=ping reason=eval_timeout_streak trigger_count=3", "reload_wait_timeout", &["reload", "eval"]).await;
}

#[tokio::test]
async fn ready_document_does_not_hide_failed_or_cancelled_probe() {
    for outcome in ["probe_failed", "cancelled"] {
        let (ctx, trace) = fixture("muse", vec![
            json!({"structuredContent":{}}), json!({"structuredContent":"interactive:false:s2-secret"}),
        ]).await;
        let reload = PageReload::start(&ctx, "list", "eval_timeout_streak", "");
        if outcome == "cancelled" {
            let probing = Notify::new();
            tokio::select! {
                _ = reload.reload_and_probe(0, async { probing.notify_one(); std::future::pending().await }) => panic!("unexpected probe completion"),
                _ = probing.notified() => (),
            }
        } else {
            assert!(!reload.reload_and_probe(0, async { false }).await.unwrap());
        }
        trace.check("site=muse muse_op=list reason=eval_timeout_streak", outcome, &["reload", "eval"]).await;
    }
}
