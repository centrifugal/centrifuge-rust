//! Which rustls crypto provider the client uses (docs/spec.md §3.3). Its own
//! test binary, because an installed provider is process-wide.

#![allow(clippy::unwrap_used, clippy::panic)] // test code

#[cfg(all(feature = "aws-lc-rs", feature = "rustls-config"))]
mod common;

/// The provider set in `TlsConfig`, then the one the app installed, win over
/// the built-in one. Each offers a single cipher suite that isn't the default
/// choice, and the server sees it.
#[cfg(all(feature = "aws-lc-rs", feature = "rustls-config"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_precedence() {
    use std::sync::Arc;
    use std::time::Duration;

    use centrifuge::{Client, ProxyConfig, TlsConfig};
    use rustls::CipherSuite;
    use rustls::crypto::aws_lc_rs;
    use tokio::net::{TcpListener, TcpStream};

    let srv = common::server().await;
    let upstream = srv.addr();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let pem = cert.cert.pem();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into());
    let cfg = rustls::ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut suites) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (conn, _) = listener.accept().await.unwrap();
            let (acceptor, tx) = (acceptor.clone(), tx.clone());
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(conn).await else {
                    return;
                };
                let suite = tls.get_ref().1.negotiated_cipher_suite().unwrap().suite();
                let _ = tx.send(suite);
                let mut up = TcpStream::connect(upstream).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut up).await;
            });
        }
    });

    let root = || TlsConfig::new().add_root_pem(pem.as_bytes()).unwrap();
    let only = |suite| {
        let mut p = aws_lc_rs::default_provider();
        p.cipher_suites = vec![suite];
        p
    };
    let connect = |tls: TlsConfig| async move {
        let client = Client::builder(format!("wss://localhost:{port}/connection/websocket"))
            .proxy(ProxyConfig::None)
            .tls(tls)
            .build()
            .unwrap();
        client.connect().unwrap();
        client.ready(Some(Duration::from_secs(15))).await.unwrap();
        client.close().await;
    };

    let chacha = aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256;
    let aes128 = aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;

    // Nothing set or installed: the built-in provider.
    connect(root()).await;
    assert_eq!(
        suites.recv().await.unwrap(),
        CipherSuite::TLS13_AES_256_GCM_SHA384
    );
    // Set for this client only; the SDK installs nothing.
    connect(root().crypto_provider(only(chacha))).await;
    assert_eq!(suites.recv().await.unwrap(), chacha.suite());
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());

    only(chacha).install_default().unwrap();
    connect(root()).await;
    assert_eq!(suites.recv().await.unwrap(), chacha.suite());
    connect(root().crypto_provider(only(aes128))).await;
    assert_eq!(suites.recv().await.unwrap(), aes128.suite());
}

/// No built-in provider and none installed: an error that says what to do.
#[cfg(not(feature = "aws-lc-rs"))]
#[tokio::test]
async fn no_provider_fails_build() {
    match centrifuge::Client::builder("wss://localhost/connection/websocket").build() {
        Err(centrifuge::Error::Configuration(e)) => {
            assert!(e.contains("install_default"), "{e}");
        }
        other => panic!("{other:?}"),
    }
}
