//! `ProxyAuthHandler` end to end: NTLM- and Kerberos-shaped 407 exchanges
//! with a scripted CONNECT proxy, lockout protection and a panicking handler.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod common;

use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use centrifuge::{
    BoxError, BoxFuture, Client, ProxyAuthContext, ProxyAuthHandler, ProxyAuthSession, ProxyConfig,
    State,
};
use common::server;
use http::HeaderValue;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// A proxy's answer to one CONNECT.
enum Reply {
    /// 200, with `Proxy-Authenticate: <final>` when given, then the tunnel.
    Tunnel(Option<&'static str>),
    /// 407 with these `Proxy-Authenticate` values; `chunked` sends the body
    /// chunked (else with Content-Length); `close` closes after it.
    Deny {
        challenges: Vec<String>,
        chunked: bool,
        close: bool,
    },
}

/// What the proxy saw: per CONNECT, the connection number and the
/// `Proxy-Authorization` value.
type Log = Arc<Mutex<Vec<(usize, Option<String>)>>>;

/// A CONNECT proxy that answers each request with `script(conn, auth)`, where
/// `conn` numbers the connection (from 0) and `auth` is the request's
/// `Proxy-Authorization`. Its state per connection is up to the script.
async fn scripted_proxy(
    script: impl Fn(usize, Option<&str>) -> Reply + Send + Sync + 'static,
) -> (u16, Log) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let log: Log = Arc::default();
    let script = Arc::new(script);
    let conns = Arc::new(AtomicUsize::new(0));
    let lg = log.clone();
    tokio::spawn(async move {
        loop {
            let (mut c, _) = l.accept().await.unwrap();
            let (script, lg) = (script.clone(), lg.clone());
            let conn = conns.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                loop {
                    let mut buf = Vec::new();
                    let mut b = [0u8; 1];
                    while !buf.ends_with(b"\r\n\r\n") {
                        if c.read(&mut b).await.unwrap_or(0) == 0 {
                            return;
                        }
                        buf.push(b[0]);
                    }
                    let req = String::from_utf8_lossy(&buf).to_string();
                    let target = req.split_whitespace().nth(1).unwrap().to_owned();
                    let auth = req
                        .lines()
                        .find_map(|l| l.strip_prefix("Proxy-Authorization: "))
                        .map(str::to_owned);
                    lg.lock().unwrap().push((conn, auth.clone()));
                    match script(conn, auth.as_deref()) {
                        Reply::Tunnel(fin) => {
                            let up = TcpStream::connect(&target).await.unwrap();
                            let mut head = "HTTP/1.1 200 Connection established\r\n".to_owned();
                            if let Some(f) = fin {
                                let _ = write!(head, "Proxy-Authenticate: {f}\r\n");
                            }
                            head.push_str("\r\n");
                            c.write_all(head.as_bytes()).await.unwrap();
                            let (mut ar, mut aw) = c.into_split();
                            let (mut br, mut bw) = up.into_split();
                            let _ = tokio::join!(
                                tokio::io::copy(&mut ar, &mut bw),
                                tokio::io::copy(&mut br, &mut aw)
                            );
                            return;
                        }
                        Reply::Deny {
                            challenges,
                            chunked,
                            close,
                        } => {
                            let body = "access denied";
                            let mut r = "HTTP/1.1 407 Proxy Authentication Required\r\n".to_owned();
                            for ch in challenges {
                                let _ = write!(r, "Proxy-Authenticate: {ch}\r\n");
                            }
                            if close {
                                r.push_str("Connection: close\r\n");
                            }
                            if chunked {
                                r.push_str("Transfer-Encoding: chunked\r\n\r\n");
                                let _ = write!(r, "{:x}\r\n{body}\r\n0\r\n\r\n", body.len());
                            } else {
                                let _ = write!(r, "Content-Length: {}\r\n\r\n{body}", body.len());
                            }
                            c.write_all(r.as_bytes()).await.unwrap();
                            if close {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    (port, log)
}

fn deny(challenges: &[&str], chunked: bool, close: bool) -> Reply {
    Reply::Deny {
        challenges: challenges.iter().map(|s| (*s).to_owned()).collect(),
        chunked,
        close,
    }
}

/// What `start` saw: failures, the certificate's length, the target.
type Start = (u32, Option<usize>, String);

/// A handler from a function of (the context's failures, the step's
/// challenges) to the next header; records every context it saw and every
/// `finish`.
#[derive(Clone, Default)]
struct Recorder {
    starts: Arc<Mutex<Vec<Start>>>,
    finished: Arc<Mutex<Vec<Vec<String>>>>,
}

struct Scripted {
    rec: Recorder,
    next: Arc<Next>,
}

struct Session {
    rec: Recorder,
    next: Arc<Next>,
    failures: u32,
    step: u32,
}

/// (the context's failures, this session's step from 0, the challenges).
type Next = dyn Fn(u32, u32, &[String]) -> Option<String> + Send + Sync;

impl ProxyAuthHandler for Scripted {
    fn start(&self, ctx: &ProxyAuthContext<'_>) -> Box<dyn ProxyAuthSession> {
        self.rec.starts.lock().unwrap().push((
            ctx.failures,
            ctx.proxy_certificate.map(<[u8]>::len),
            ctx.target.to_owned(),
        ));
        Box::new(Session {
            rec: self.rec.clone(),
            next: self.next.clone(),
            failures: ctx.failures,
            step: 0,
        })
    }
}

impl ProxyAuthSession for Session {
    fn step<'a>(
        &'a mut self,
        challenges: &'a [HeaderValue],
    ) -> BoxFuture<'a, Result<Option<HeaderValue>, BoxError>> {
        Box::pin(async move {
            let ch: Vec<String> = challenges
                .iter()
                .map(|c| c.to_str().unwrap().to_owned())
                .collect();
            let next = (self.next)(self.failures, self.step, &ch);
            self.step += 1;
            Ok(next.map(|v| HeaderValue::from_str(&v).unwrap()))
        })
    }

    fn finish(&mut self, challenges: &[HeaderValue]) -> Result<(), BoxError> {
        self.rec.finished.lock().unwrap().push(
            challenges
                .iter()
                .map(|c| c.to_str().unwrap().to_owned())
                .collect(),
        );
        Ok(())
    }
}

fn handler(
    next: impl Fn(u32, u32, &[String]) -> Option<String> + Send + Sync + 'static,
) -> (Scripted, Recorder) {
    let rec = Recorder::default();
    let next: Arc<Next> = Arc::new(next);
    (
        Scripted {
            rec: rec.clone(),
            next,
        },
        rec,
    )
}

fn proxy(port: u16) -> ProxyConfig {
    ProxyConfig::http(format!("http://127.0.0.1:{port}").parse().unwrap(), None)
}

/// NTLM's shape: a bare challenge, the client's first message, the proxy's
/// challenge (chunked body) and the response, all on one connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ntlm_two_rounds_on_one_connection() {
    let srv = server().await;
    let (port, log) = scripted_proxy(|conn, auth| match auth {
        None => deny(&["NTLM", "Negotiate"], false, false),
        Some("NTLM type1") => deny(&[&format!("NTLM challenge-{conn}")], true, false),
        Some(a) if a == format!("NTLM type3-challenge-{conn}") => Reply::Tunnel(None),
        Some(_) => deny(&["NTLM"], false, true),
    })
    .await;
    let (h, rec) = handler(|_, _, ch| {
        if ch.iter().any(|c| c == "NTLM") {
            Some("NTLM type1".into())
        } else {
            let c = ch.iter().find_map(|c| c.strip_prefix("NTLM "))?;
            Some(format!("NTLM type3-{c}"))
        }
    });
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(port))
        .proxy_auth_handler(h)
        .build()
        .unwrap();
    client.connect().unwrap();
    client.ready(Some(Duration::from_secs(5))).await.unwrap();
    let log = log.lock().unwrap().clone();
    assert_eq!(log.len(), 3, "{log:?}");
    assert!(log.iter().all(|(c, _)| *c == 0), "one connection: {log:?}");
    let starts = rec.starts.lock().unwrap().clone();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].0, 0, "no failures yet");
    assert_eq!(starts[0].1, None, "no certificate from an http:// proxy");
    assert_eq!(starts[0].2, format!("127.0.0.1:{}", srv.addr().port()));
    client.close().await;
}

/// Kerberos's shape: the proxy closes after the bare 407, the token goes on a
/// new connection, and the proxy's final token reaches `finish`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negotiate_after_the_proxy_closed_and_final_token() {
    let srv = server().await;
    let (port, log) = scripted_proxy(|_, auth| match auth {
        Some("Negotiate token") => Reply::Tunnel(Some("Negotiate mutual")),
        _ => deny(&["Negotiate"], false, true),
    })
    .await;
    let (h, rec) = handler(|_, _, ch| {
        ch.iter()
            .any(|c| c == "Negotiate")
            .then(|| "Negotiate token".to_owned())
    });
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(port))
        .proxy_auth_handler(h)
        .build()
        .unwrap();
    client.connect().unwrap();
    client.ready(Some(Duration::from_secs(5))).await.unwrap();
    let log = log.lock().unwrap().clone();
    assert_eq!(
        log,
        vec![(0, None), (1, Some("Negotiate token".into()))],
        "the token goes on a new connection"
    );
    assert_eq!(
        rec.finished.lock().unwrap().clone(),
        vec![vec!["Negotiate mutual".to_owned()]]
    );
    client.close().await;
}

/// A rejected handshake counts in `failures`, so a handler can stop sending
/// credentials instead of locking the account with each reconnect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failures_let_the_handler_stop_trying() {
    let srv = server().await;
    let (port, log) = scripted_proxy(|_, _| deny(&["Negotiate"], false, false)).await;
    // Kerberos-like: one token per session, and none after a rejection.
    let (h, rec) = handler(|failures, step, _| {
        (failures == 0 && step == 0).then(|| "Negotiate wrong".to_owned())
    });
    let errors = Arc::new(Mutex::new(Vec::new()));
    let e = errors.clone();
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(port))
        .proxy_auth_handler(h)
        .min_reconnect_delay(Duration::from_millis(50))
        .max_reconnect_delay(Duration::from_millis(100))
        .on_error(move |_, ev| e.lock().unwrap().push(format!("{:?}", ev.error.kind)))
        .build()
        .unwrap();
    client.connect().unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(client.state(), State::Connecting, "keeps retrying");
    let tries = log
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, a)| a.is_some())
        .count();
    assert_eq!(tries, 1, "one login attempt, then none");
    let starts = rec.starts.lock().unwrap().clone();
    assert!(starts.len() >= 2, "{starts:?}");
    assert_eq!(starts[0].0, 0);
    assert!(starts[1..].iter().all(|s| s.0 == 1), "{starts:?}");
    assert!(
        errors
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.contains("status: Some(407)")),
        "a 407 transport error"
    );
    client.close().await;
    assert_eq!(srv.connects(), 0);
}

struct Panics;

impl ProxyAuthHandler for Panics {
    fn start(&self, _: &ProxyAuthContext<'_>) -> Box<dyn ProxyAuthSession> {
        Box::new(Panics)
    }
}

impl ProxyAuthSession for Panics {
    fn step<'a>(
        &'a mut self,
        _: &'a [HeaderValue],
    ) -> BoxFuture<'a, Result<Option<HeaderValue>, BoxError>> {
        Box::pin(async { panic!("handler bug") })
    }
}

/// A panicking handler fails the attempt with a 407 error; the client keeps
/// running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_handler_is_a_connect_error() {
    let srv = server().await;
    let (port, _) = scripted_proxy(|_, _| deny(&["Negotiate"], false, false)).await;
    let errors = Arc::new(Mutex::new(Vec::new()));
    let e = errors.clone();
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(port))
        .proxy_auth_handler(Panics)
        .min_reconnect_delay(Duration::from_millis(50))
        .on_error(move |_, ev| e.lock().unwrap().push(format!("{:?}", ev.error)))
        .build()
        .unwrap();
    client.connect().unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(client.state(), State::Connecting);
    let errors = errors.lock().unwrap().clone();
    assert!(errors.iter().any(|e| e.contains("panicked")), "{errors:?}");
    client.close().await;
}

/// A handler that never gives up still gets at most two steps per session:
/// a third would only be another login attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_takes_at_most_two_steps() {
    let srv = server().await;
    let (port, log) = scripted_proxy(|_, _| deny(&["Negotiate"], false, false)).await;
    let (h, _) = handler(|_, _, _| Some("Negotiate again".to_owned()));
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(port))
        .proxy_auth_handler(h)
        .min_reconnect_delay(Duration::from_millis(50))
        .max_reconnect_delay(Duration::from_millis(100))
        .build()
        .unwrap();
    client.connect().unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    client.close().await;
    let log = log.lock().unwrap().clone();
    let conns = log.iter().map(|(c, _)| *c).max().unwrap() + 1;
    for conn in 0..conns {
        let tries = log
            .iter()
            .filter(|(c, a)| *c == conn && a.is_some())
            .count();
        assert!(tries <= 2, "connection {conn}: {tries} tries: {log:?}");
    }
}

struct FailsAtTheKdc(Arc<Mutex<Vec<u32>>>);

impl ProxyAuthHandler for FailsAtTheKdc {
    fn start(&self, ctx: &ProxyAuthContext<'_>) -> Box<dyn ProxyAuthSession> {
        self.0.lock().unwrap().push(ctx.failures);
        Box::new(KdcSession(ctx.failures))
    }
}

struct KdcSession(u32);

impl ProxyAuthSession for KdcSession {
    fn step<'a>(
        &'a mut self,
        _: &'a [HeaderValue],
    ) -> BoxFuture<'a, Result<Option<HeaderValue>, BoxError>> {
        let failures = self.0;
        Box::pin(async move {
            if failures > 0 {
                return Ok(None);
            }
            Err("PREAUTH_FAILED".into())
        })
    }
}

/// A step's error counts as a failure even though the proxy saw no header:
/// Kerberos with a wrong password fails at the KDC, and that is a login
/// attempt too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_error_counts_as_a_failure() {
    let srv = server().await;
    let (port, log) = scripted_proxy(|_, _| deny(&["Negotiate"], false, false)).await;
    let starts = Arc::new(Mutex::new(Vec::new()));
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(port))
        .proxy_auth_handler(FailsAtTheKdc(starts.clone()))
        .min_reconnect_delay(Duration::from_millis(50))
        .max_reconnect_delay(Duration::from_millis(100))
        .build()
        .unwrap();
    client.connect().unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    client.close().await;
    let starts = starts.lock().unwrap().clone();
    assert!(starts.len() >= 2, "{starts:?}");
    assert_eq!(starts[0], 0);
    assert!(starts[1..].iter().all(|f| *f == 1), "{starts:?}");
    assert!(
        log.lock().unwrap().iter().all(|(_, a)| a.is_none()),
        "no header ever reached the proxy"
    );
}

/// Records the proxy port and `failures` at each start; sends a token only
/// while `failures` is 0.
struct PerProxy(Arc<Mutex<Vec<(u16, u32)>>>);

impl ProxyAuthHandler for PerProxy {
    fn start(&self, ctx: &ProxyAuthContext<'_>) -> Box<dyn ProxyAuthSession> {
        self.0
            .lock()
            .unwrap()
            .push((ctx.proxy.port().unwrap(), ctx.failures));
        Box::new(OneToken(ctx.failures == 0))
    }
}

struct OneToken(bool);

impl ProxyAuthSession for OneToken {
    fn step<'a>(
        &'a mut self,
        _: &'a [HeaderValue],
    ) -> BoxFuture<'a, Result<Option<HeaderValue>, BoxError>> {
        let send = std::mem::take(&mut self.0);
        Box::pin(async move { Ok(send.then(|| HeaderValue::from_static("Negotiate ok"))) })
    }
}

/// Failures count per proxy: a wrong password for one proxy doesn't stop the
/// handler from trying another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failures_count_per_proxy() {
    let srv = server().await;
    let (a, _) = scripted_proxy(|_, _| deny(&["Negotiate"], false, false)).await;
    let (b, _) = scripted_proxy(|_, auth| match auth {
        Some("Negotiate ok") => Reply::Tunnel(None),
        _ => deny(&["Negotiate"], false, false),
    })
    .await;
    let starts = Arc::new(Mutex::new(Vec::new()));
    let client = Client::builder(srv.ws_url())
        .proxy(proxy(a))
        .proxy_auth_handler(PerProxy(starts.clone()))
        .min_reconnect_delay(Duration::from_millis(50))
        .max_reconnect_delay(Duration::from_millis(100))
        .build()
        .unwrap();
    client.connect().unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    client.set_proxy(proxy(b)).unwrap();
    client.ready(Some(Duration::from_secs(5))).await.unwrap();
    client.close().await;
    let starts = starts.lock().unwrap().clone();
    assert!(
        starts.iter().any(|&(p, f)| p == a && f >= 1),
        "proxy A failed: {starts:?}"
    );
    assert_eq!(
        starts.iter().find(|&&(p, _)| p == b),
        Some(&(b, 0)),
        "proxy B starts from 0: {starts:?}"
    );
}
