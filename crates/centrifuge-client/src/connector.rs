//! The app's own connections: `ClientBuilder::connector` (docs/spec.md §5.2).

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncWrite};
use url::Url;

/// What a [`ClientBuilder::connector`](crate::ClientBuilder::connector) is
/// asked for: a byte stream to `host:port`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ConnectRequest {
    /// The URL this connection is for: a transport endpoint, or the
    /// emulation endpoint of HTTP-streaming.
    pub url: Url,
    /// The host to reach: a name, or an address (IPv6 without brackets).
    pub host: String,
    /// The port to reach.
    pub port: u16,
}

/// A byte stream from a connector.
pub(crate) trait ConnIo: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> ConnIo for T {}

/// A connection the connector made.
pub(crate) type ConnectedIo = Pin<Box<dyn ConnIo>>;

type ConnectFuture = Pin<Box<dyn Future<Output = io::Result<ConnectedIo>> + Send>>;

/// The connector, boxed.
pub(crate) type ConnectFn = Arc<dyn Fn(ConnectRequest) -> ConnectFuture + Send + Sync>;

pub(crate) fn boxed<F, Fut, S>(f: F) -> ConnectFn
where
    F: Fn(ConnectRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<S>> + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    Arc::new(move |req| {
        let fut = f(req);
        Box::pin(async move {
            let io: ConnectedIo = Box::pin(fut.await?);
            Ok(io)
        })
    })
}
