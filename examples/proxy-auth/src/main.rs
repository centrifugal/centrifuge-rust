//! Real checks of `proxy_auth_handler`: the client connects to Centrifugo
//! through Squid, which asks for Kerberos (Negotiate) or NTLM and verifies
//! them for real (an MIT KDC, and NTLM against a user file). The handler uses
//! the `sspi` crate, as an app could.
//!
//! Start the services first (see compose.yml), then:
//!
//!     cargo run --manifest-path examples/proxy-auth/Cargo.toml

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use centrifuge::{
    BoxError, BoxFuture, Client, ProxyAuthContext, ProxyAuthHandler, ProxyAuthSession, ProxyConfig,
    State, TlsConfig,
};
use http::HeaderValue;
use sspi::{
    AuthIdentity, BufferType, ClientRequestFlags, CredentialUse, DataRepresentation, Kerberos,
    KerberosConfig, Ntlm, SecurityBuffer, SecurityStatus, Sspi, SspiImpl, Username,
};

const TARGET: &str = "ws://centrifugo:8000/connection/websocket";
const KDC: &str = "tcp://127.0.0.1:8888";
/// The proxy's Kerberos service. A handler would usually derive it from
/// `ctx.proxy` (`HTTP/<proxy host>`); here the proxy is 127.0.0.1.
const SPN: &str = "HTTP/proxy.example.test";
/// How long the handler pauses a proxy after a failure.
const PAUSE: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Copy, PartialEq)]
enum Mech {
    Ntlm,
    Kerberos,
}

impl Mech {
    fn scheme(self) -> &'static str {
        match self {
            Mech::Ntlm => "NTLM",
            Mech::Kerberos => "Negotiate",
        }
    }
}

/// What the handler did, for the checks.
#[derive(Default)]
struct Seen {
    /// Messages that carry credentials: NTLM's last one, Kerberos's token
    /// (each needs the password).
    logins: AtomicU32,
    /// `ctx.failures` at each start.
    failures: Mutex<Vec<u32>>,
    /// `ctx.proxy_certificate` lengths at each start.
    certs: Mutex<Vec<Option<usize>>>,
    /// What `finish` got.
    finished: Mutex<Vec<Vec<String>>>,
}

/// A handler for one mechanism and one user. After a failure it pauses that
/// proxy for `retry_after`, then tries once more: a wrong password isn't
/// retried on every reconnect (which could lock the account), and a passing
/// outage (an unreachable KDC fails too) doesn't stop it for good.
struct Handler {
    mech: Mech,
    user: &'static str,
    password: &'static str,
    retry_after: Duration,
    /// Per proxy: when its pause began.
    paused: Mutex<HashMap<String, Instant>>,
    seen: Arc<Seen>,
}

impl Handler {
    /// Whether to skip this handshake.
    fn pause(&self, ctx: &ProxyAuthContext<'_>) -> bool {
        let mut paused = self.paused.lock().unwrap();
        let key = ctx.proxy.to_string();
        if ctx.failures == 0 {
            paused.remove(&key);
            return false;
        }
        match paused.get(&key) {
            Some(since) if since.elapsed() < self.retry_after => true,
            Some(_) => {
                // One more try; a failure starts a new pause.
                paused.insert(key, Instant::now());
                false
            }
            None => {
                paused.insert(key, Instant::now());
                true
            }
        }
    }
}

impl ProxyAuthHandler for Handler {
    fn start(&self, ctx: &ProxyAuthContext<'_>) -> Box<dyn ProxyAuthSession> {
        self.seen.failures.lock().unwrap().push(ctx.failures);
        self.seen
            .certs
            .lock()
            .unwrap()
            .push(ctx.proxy_certificate.map(<[u8]>::len));
        Box::new(Session {
            mech: self.mech,
            user: self.user,
            password: self.password,
            give_up: self.pause(ctx),
            done: false,
            ctx: None,
            seen: self.seen.clone(),
        })
    }
}

enum Ctx {
    Ntlm(Box<Ntlm>, <Ntlm as SspiImpl>::CredentialsHandle),
    Kerberos(Box<Kerberos>, <Kerberos as SspiImpl>::CredentialsHandle),
}

struct Session {
    mech: Mech,
    user: &'static str,
    password: &'static str,
    give_up: bool,
    /// The context is complete: a 407 now is a rejection.
    done: bool,
    ctx: Option<Ctx>,
    seen: Arc<Seen>,
}

impl Session {
    fn identity(&self) -> Result<AuthIdentity, BoxError> {
        let username = match self.mech {
            Mech::Ntlm => Username::new(self.user, Some("EXAMPLE"))?,
            // EXAMPLE.TEST\alice: with an @, sspi sends an Active Directory
            // enterprise name, which an MIT KDC doesn't look up.
            Mech::Kerberos => Username::new(self.user, Some("EXAMPLE.TEST"))?,
        };
        Ok(AuthIdentity {
            username,
            password: self.password.to_owned().into(),
        })
    }

    fn init(&mut self) -> Result<(), BoxError> {
        let identity = self.identity()?;
        self.ctx = Some(match self.mech {
            Mech::Ntlm => {
                let mut ntlm = Ntlm::new();
                let creds = ntlm
                    .acquire_credentials_handle()
                    .with_credential_use(CredentialUse::Outbound)
                    .with_auth_data(&identity)
                    .execute(&mut ntlm)?
                    .credentials_handle;
                Ctx::Ntlm(Box::new(ntlm), creds)
            }
            Mech::Kerberos => {
                let cfg = KerberosConfig::new_with_kdc_url(KDC, "client".into());
                let mut krb = Kerberos::new_client_from_config(cfg)?;
                let creds = krb
                    .acquire_credentials_handle()
                    .with_credential_use(CredentialUse::Outbound)
                    .with_auth_data(&identity.into())
                    .execute(&mut krb)?
                    .credentials_handle;
                Ctx::Kerberos(Box::new(krb), creds)
            }
        });
        Ok(())
    }
}

/// One SSPI step: the server's token in, ours out. Blocking: Kerberos talks
/// to the KDC.
fn sspi_step(ctx: &mut Ctx, input: Vec<u8>) -> Result<(Vec<u8>, SecurityStatus), BoxError> {
    {
        let mut out = vec![SecurityBuffer::new(Vec::new(), BufferType::Token)];
        let mut inp = vec![SecurityBuffer::new(input, BufferType::Token)];
        let status = match ctx {
            Ctx::Ntlm(ntlm, creds) => {
                let mut b = ntlm
                    .initialize_security_context()
                    .with_credentials_handle(creds)
                    .with_context_requirements(ClientRequestFlags::ALLOCATE_MEMORY)
                    .with_target_data_representation(DataRepresentation::Native)
                    .with_target_name(SPN)
                    .with_input(&mut inp)
                    .with_output(&mut out);
                let r = ntlm
                    .initialize_security_context_impl(&mut b)?
                    .resolve_to_result()?;
                if matches!(
                    r.status,
                    SecurityStatus::CompleteAndContinue | SecurityStatus::CompleteNeeded
                ) {
                    ntlm.complete_auth_token(&mut out)?;
                }
                r.status
            }
            Ctx::Kerberos(krb, creds) => {
                let mut b = krb
                    .initialize_security_context()
                    .with_credentials_handle(creds)
                    .with_context_requirements(ClientRequestFlags::MUTUAL_AUTH)
                    .with_target_data_representation(DataRepresentation::Native)
                    .with_target_name(SPN)
                    .with_input(&mut inp)
                    .with_output(&mut out);
                krb.initialize_security_context_impl(&mut b)?
                    .resolve_with_default_network_client()?
                    .status
            }
        };
        Ok((out.remove(0).buffer, status))
    }
}

impl ProxyAuthSession for Session {
    fn step<'a>(
        &'a mut self,
        challenges: &'a [HeaderValue],
    ) -> BoxFuture<'a, Result<Option<HeaderValue>, BoxError>> {
        Box::pin(async move {
            let scheme = self.mech.scheme();
            // Our scheme's challenge: "NTLM" alone, or "NTLM <token>".
            let Some(token) = challenges
                .iter()
                .filter_map(|c| c.to_str().ok())
                .find_map(|c| {
                    let rest = c.strip_prefix(scheme)?;
                    (rest.is_empty() || rest.starts_with(' ')).then(|| rest.trim().to_owned())
                })
            else {
                return Ok(None);
            };
            if self.give_up || self.done {
                return Ok(None);
            }
            if self.ctx.is_none() {
                self.init()?;
            }
            // NTLM's first message carries no credentials; its second does.
            // Kerberos logs in at the KDC on its first step.
            if self.mech == Mech::Kerberos || !token.is_empty() {
                self.seen.logins.fetch_add(1, Ordering::SeqCst);
            }
            let input = B64.decode(&token)?;
            // SSPI blocks (Kerberos talks to the KDC): off the async threads,
            // with the context moved there and back.
            let mut ctx = self.ctx.take().expect("initialised");
            let (ctx, r) = tokio::task::spawn_blocking(move || {
                let r = sspi_step(&mut ctx, input);
                (ctx, r)
            })
            .await?;
            self.ctx = Some(ctx);
            let (out, status) = r?;
            self.done = matches!(status, SecurityStatus::Ok | SecurityStatus::CompleteNeeded);
            Ok(Some(HeaderValue::from_str(&format!(
                "{scheme} {}",
                B64.encode(out)
            ))?))
        })
    }

    fn finish(&mut self, challenges: &[HeaderValue]) -> Result<(), BoxError> {
        self.seen.finished.lock().unwrap().push(
            challenges
                .iter()
                .map(|c| c.to_str().unwrap_or_default().to_owned())
                .collect(),
        );
        Ok(())
    }
}

fn client(
    proxy: &str,
    mech: Mech,
    password: &'static str,
    retry_after: Duration,
    seen: &Arc<Seen>,
) -> Client {
    let mut b = Client::builder(TARGET)
        .proxy(ProxyConfig::http(proxy.parse().unwrap(), None))
        .proxy_auth_handler(Handler {
            mech,
            user: "alice",
            password,
            retry_after,
            paused: Mutex::default(),
            seen: seen.clone(),
        })
        .min_reconnect_delay(Duration::from_millis(200))
        .max_reconnect_delay(Duration::from_millis(400))
        .on_error(|_, e| {
            if std::env::var_os("VERBOSE").is_some() {
                eprintln!("  client error: {}", e.error);
            }
        });
    if proxy.starts_with("https") {
        let pem = std::fs::read("examples/proxy-auth/tls/proxy.crt")
            .or_else(|_| std::fs::read("tls/proxy.crt"))
            .expect("tls/proxy.crt, written by the squid container");
        b = b.tls(TlsConfig::new().add_root_pem(&pem).unwrap());
    }
    b.build().unwrap()
}

/// Connects; Ok when the client gets to Connected.
async fn connects(c: &Client) -> Result<(), String> {
    c.connect().map_err(|e| e.to_string())?;
    let r = c.ready(Some(Duration::from_secs(10))).await;
    c.close().await;
    r.map_err(|e| e.to_string())
}

/// Lets a client with a wrong password retry for a while; returns its state
/// then.
async fn keeps_failing(c: &Client) -> State {
    c.connect().unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let s = c.state();
    c.close().await;
    s
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let mut failed = 0;
    let mut check = |name: &str, ok: bool, detail: String| {
        println!("{} {name}: {detail}", if ok { "PASS" } else { "FAIL" });
        if !ok {
            failed += 1;
        }
    };

    for (mech, name) in [(Mech::Ntlm, "NTLM"), (Mech::Kerberos, "Kerberos")] {
        let seen = Arc::<Seen>::default();
        let r = connects(&client(
            "http://127.0.0.1:3128",
            mech,
            "alicepw",
            PAUSE,
            &seen,
        ))
        .await;
        check(
            &format!("{name}: right password connects"),
            r.is_ok(),
            format!(
                "{r:?}, logins {}, finish {:?}",
                seen.logins.load(Ordering::SeqCst),
                seen.finished.lock().unwrap()
            ),
        );

        let seen = Arc::<Seen>::default();
        let state = keeps_failing(&client(
            "http://127.0.0.1:3128",
            mech,
            "wrong",
            PAUSE,
            &seen,
        ))
        .await;
        let logins = seen.logins.load(Ordering::SeqCst);
        let failures = seen.failures.lock().unwrap().clone();
        check(
            &format!("{name}: wrong password tries once, then pauses"),
            state == State::Connecting && logins == 1 && failures.iter().skip(1).all(|f| *f >= 1),
            format!("state {state:?}, logins {logins}, failures at start {failures:?}"),
        );
    }

    let seen = Arc::<Seen>::default();
    let r = connects(&client(
        "https://localhost:3129",
        Mech::Ntlm,
        "alicepw",
        PAUSE,
        &seen,
    ))
    .await;
    let certs = seen.certs.lock().unwrap().clone();
    check(
        "NTLM over an https:// proxy gets the proxy's certificate",
        r.is_ok() && !certs.is_empty() && certs.iter().all(|c| c.is_some_and(|n| n > 0)),
        format!("{r:?}, certificate lengths {certs:?}"),
    );

    // With a short pause, the handler tries again once per pause: it doesn't
    // stop for good (a KDC outage counts as a failure too), and doesn't try
    // on every reconnect either.
    let seen = Arc::<Seen>::default();
    let pause = Duration::from_secs(1);
    keeps_failing(&client(
        "http://127.0.0.1:3128",
        Mech::Kerberos,
        "wrong",
        pause,
        &seen,
    ))
    .await;
    let logins = seen.logins.load(Ordering::SeqCst);
    let starts = seen.failures.lock().unwrap().len();
    check(
        "Kerberos: wrong password is tried again once per pause",
        (2..=4).contains(&logins) && starts > logins as usize,
        format!("{logins} logins in 3 s with a 1 s pause, {starts} handshakes"),
    );

    if failed > 0 {
        println!("{failed} check(s) failed");
        std::process::exit(1);
    }
    println!("all checks passed");
}
