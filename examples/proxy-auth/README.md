# Proxy login with NTLM and Kerberos

A `proxy_auth_handler` for NTLM and Kerberos built on the [`sspi`](https://crates.io/crates/sspi) crate, checked against real servers:

- Squid, asking for Kerberos (Negotiate) or NTLM,
- an MIT Kerberos server (KDC) for a test realm, `EXAMPLE.TEST`,
- Centrifugo behind the proxy.

The user is `alice` with the password `alicepw`. Run it from the repository root, with Docker:

```sh
docker compose -f examples/proxy-auth/compose.yml up -d --build --wait
cargo run --manifest-path examples/proxy-auth/Cargo.toml
docker compose -f examples/proxy-auth/compose.yml down -v
```

It checks that:

- the right password connects, with NTLM and with Kerberos;
- a wrong password is tried once, and then not on every reconnect, so the account isn't locked: the handler pauses that proxy (15 minutes here) and then tries once more, so a passing outage doesn't stop it for good (checked with a 1-second pause);
- through an `https://` proxy, the handler gets the proxy's certificate.

Set `VERBOSE=1` to see the client's errors.

[`src/main.rs`](src/main.rs) is the handler to copy from. Two things in it are specific to this setup:

- The Kerberos service name is fixed (`HTTP/proxy.example.test`), because the proxy runs on 127.0.0.1. Usually it's `HTTP/<proxy host>`, from `ctx.proxy`.
- The user and password are given explicitly. An app on a Windows domain would rather use the logged-in user's credentials, for example through Windows SSPI.
