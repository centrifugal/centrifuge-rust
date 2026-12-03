//! `ClientBuilder::connector`: the app's own connections, for both
//! transports.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use centrifuge::{Client, Error, ProxyConfig, State, TransportEndpoint};
use common::server;
use tokio::net::TcpStream;

/// Every connection goes through the connector: the endpoints' host doesn't
/// resolve, so nothing else could reach the server. HTTP-streaming calls it
/// for its stream and for its emulation requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_transports_connect_through_the_connector() {
    let srv = server().await;
    let addr = srv.addr();
    let port = addr.port();
    for ep in [
        TransportEndpoint::websocket(format!(
            "ws://centrifugo.invalid:{port}/connection/websocket"
        )),
        TransportEndpoint::http_stream(format!(
            "http://centrifugo.invalid:{port}/connection/http_stream"
        )),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s = seen.clone();
        let client = Client::builder_with_transports([ep.clone()])
            .connector(move |req| {
                s.lock()
                    .unwrap()
                    .push((req.host.clone(), req.port, req.url.path().to_owned()));
                // The app's own path: here, straight to the server.
                TcpStream::connect(addr)
            })
            .build()
            .unwrap();
        client.connect().unwrap();
        client.ready(Some(Duration::from_secs(5))).await.unwrap();
        // Over HTTP-streaming, a call goes through an emulation request.
        client.publish("p", r#"{"x":1}"#).await.unwrap();
        client.close().await;
        let seen = seen.lock().unwrap().clone();
        assert!(
            seen.iter()
                .all(|(h, p, _)| h == "centrifugo.invalid" && *p == port),
            "{ep:?}: {seen:?}"
        );
        let paths: Vec<&str> = seen.iter().map(|(_, _, p)| p.as_str()).collect();
        if paths.contains(&"/connection/http_stream") {
            assert!(paths.contains(&"/emulation"), "{paths:?}");
        } else {
            assert!(paths.contains(&"/connection/websocket"), "{paths:?}");
        }
    }
}

/// A connector error is a transport error: the client keeps retrying.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connector_error_is_a_transport_error() {
    let srv = server().await;
    let errors = Arc::new(Mutex::new(Vec::new()));
    let e = errors.clone();
    let client = Client::builder(srv.ws_url())
        .connector(|_| async {
            Err::<TcpStream, _>(std::io::Error::other("no route to Centrifugo"))
        })
        .min_reconnect_delay(Duration::from_millis(50))
        .on_error(move |_, ev| e.lock().unwrap().push(ev.error.to_string()))
        .build()
        .unwrap();
    client.connect().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(client.state(), State::Connecting);
    let errors = errors.lock().unwrap().clone();
    assert!(
        errors
            .iter()
            .any(|e| e.contains("connector: no route to Centrifugo")),
        "{errors:?}"
    );
    client.close().await;
    assert_eq!(srv.connects(), 0);
}

/// The connector decides the path, so a proxy setting alongside it is a
/// configuration error rather than silently ignored.
#[tokio::test]
async fn a_proxy_with_a_connector_fails_build() {
    let err = Client::builder("ws://example.com/connection/websocket")
        .proxy(ProxyConfig::None)
        .connector(|req| TcpStream::connect((req.host, req.port)))
        .build()
        .unwrap_err();
    assert!(
        matches!(&err, Error::Configuration(m) if m.contains("remove proxy()")),
        "{err}"
    );
}
