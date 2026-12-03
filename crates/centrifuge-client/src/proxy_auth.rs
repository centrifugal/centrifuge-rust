//! Proxy authentication the client can't do itself (NTLM, Kerberos/Negotiate,
//! Digest, tokens): the app computes the `Proxy-Authorization` values, the
//! client runs the CONNECT round trips (docs/spec.md §5.2).

use std::future::Future;
use std::pin::Pin;

use http::HeaderValue;
use url::Url;

use crate::error::BoxError;

/// A boxed, `Send` future, as [`ProxyAuthSession::step`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Answers an HTTP proxy's authentication challenges (`407 Proxy
/// Authentication Required`) that Basic credentials can't: NTLM,
/// Kerberos/Negotiate, Digest, tokens. Set it with
/// [`ClientBuilder::proxy_auth_handler`](crate::ClientBuilder::proxy_auth_handler).
///
/// The client runs the CONNECT round trips on one connection; the handler
/// only computes header values, with whatever library the app chooses (SSPI,
/// GSSAPI, `sspi`, …). It applies to every HTTP(S) proxy, however it was
/// chosen: [`ProxyConfig::System`](crate::ProxyConfig::System), the
/// environment, a fixed proxy or [`ProxyConfig::custom`](crate::ProxyConfig::custom).
/// SOCKS5 proxies take username/password ([`ProxyAuth`](crate::ProxyAuth))
/// only.
///
/// Connections may open in parallel, so `start` may be called concurrently.
///
/// Methods added to this trait later will have default implementations.
pub trait ProxyAuthHandler: Send + Sync + 'static {
    /// A new handshake, for one proxy connection.
    fn start(&self, ctx: &ProxyAuthContext<'_>) -> Box<dyn ProxyAuthSession>;
}

/// One handshake with the proxy. NTLM needs two steps, Kerberos usually one.
///
/// Methods added to this trait later will have default implementations.
pub trait ProxyAuthSession: Send {
    /// Called after each 407 with its `Proxy-Authenticate` values as received
    /// (one header may hold several challenges). Returns the next
    /// `Proxy-Authorization` value, or `None` to give up.
    ///
    /// A 407 after your last message (NTLM's response, Kerberos's token)
    /// means the proxy rejected it: return `None` rather than try again, as
    /// each try is a login attempt. The client allows at most two steps per
    /// session.
    ///
    /// An error or `None` ends this connect attempt with the same error as an
    /// unanswered 407; the client retries later with backoff. The handshake
    /// timeout covers the whole handshake.
    ///
    /// Don't block in the future: run a blocking library (a Kerberos client
    /// that talks to the KDC synchronously, say) with
    /// `tokio::task::spawn_blocking`.
    fn step<'a>(
        &'a mut self,
        challenges: &'a [HeaderValue],
    ) -> BoxFuture<'a, Result<Option<HeaderValue>, BoxError>>;

    /// The proxy accepted (2xx), with any `Proxy-Authenticate` values it sent
    /// along (Kerberos mutual authentication). An error rejects the tunnel.
    ///
    /// # Errors
    ///
    /// When the proxy's final token doesn't check out.
    fn finish(&mut self, challenges: &[HeaderValue]) -> Result<(), BoxError> {
        let _ = challenges;
        Ok(())
    }
}

/// What a [`ProxyAuthHandler`] may need to start a handshake.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct ProxyAuthContext<'a> {
    /// The proxy. Its host gives the Kerberos service name, `HTTP/<host>`.
    pub proxy: &'a Url,
    /// Where the tunnel goes, `host:port`.
    pub target: &'a str,
    /// For an `https://` proxy: its TLS certificate (DER), for channel
    /// binding (Windows "Extended Protection").
    pub proxy_certificate: Option<&'a [u8]>,
    /// Handshakes with this proxy that failed in a row, 0 after one
    /// succeeds: the proxy rejected them, or a step returned an error or
    /// panicked (a Kerberos login can fail at the KDC before the proxy sees
    /// anything). A step returning `None` doesn't count.
    ///
    /// The client retries forever, and each try with a wrong password is a
    /// failed login, which can lock the account. So when this is above zero,
    /// give up (return `None` from the first step, contacting nothing) until
    /// the user changes the credentials or a while has passed: account
    /// lockout windows are typically 15 to 30 minutes. Giving up for good
    /// would also stop the client after a passing outage, as an unreachable
    /// KDC counts too.
    pub failures: u32,
}
