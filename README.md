# websock

WebSocket clients for Tokio and browser WebAssembly, with a native server and
optional multiplexing. The libraries require Rust 1.88 or later.

```toml
[dependencies]
websock = "0.7"
```

```rust
use websock::{ClientBuilder, Message, Result};

async fn echo(url: &str) -> Result<Message> {
    let mut conn = ClientBuilder::new().build().connect(url).await?;
    conn.send(Message::Text("hello".into())).await?;
    let reply = conn.recv().await?;
    conn.close().await?;
    Ok(reply)
}
```

Run the native echo server and client in separate terminals.

```sh
cargo run -p websock --example echo-server
cargo run -p websock --example echo-client -- --url ws://127.0.0.1:9001
```

- [API documentation](https://docs.rs/websock) 
- [Native examples](https://github.com/foctal/websock/tree/main/websock/examples) 
- [Browser demo](https://github.com/foctal/websock/tree/main/websock-wasm-demo)

## Transports

On native targets, `websock` uses Tokio and Tungstenite. The default TLS client
uses bundled Mozilla roots. Use `with_system_roots()` to use the host trust
store, or `with_server_certificates()` to supply trust anchors.

On `wasm32-unknown-unknown`, the client uses the browser WebSocket API.
The browser manages TLS and request headers. Custom request headers are
ignored. Both transports provide `stream::split` for separate send and receive
handles.

`WebSocketLimits` defaults to a 16 MiB incoming message limit, a 4 MiB native
frame limit, and a 16 MiB write-buffer limit. Configure these with
`ClientBuilder::with_limits` or the native `ServerBuilder::with_limits`.
In browsers, the write limit includes the new payload and the bytes already
queued by the browser.

## Multiplexed streams

Use `websock-mux = "0.7"` for independent unidirectional and bidirectional
streams over a single WebSocket. Both endpoints must negotiate
`websock-mux-1`. Session `Limits` control stream counts, queues, batching,
and per-stream flow control.

- [Multiplexing API](https://docs.rs/websock-mux)
- [Wire protocol](https://github.com/foctal/websock/blob/main/docs/mux-protocol.md) 
- [Mux examples](https://github.com/foctal/websock/tree/main/websock-mux/examples)

## Upgrading from 0.6

Mux readers drain buffered data before reporting how the stream ended. Only
FIN produces EOF. Handle `Error::StreamReset(code)` for peer resets and
`Error::Closed` for a session that ends before FIN. The error enum is now non-exhaustive.
Include a fallback arm when matching on `Error`. Both `AsyncRead` implementations report
`ConnectionReset` for a reset and `UnexpectedEof` for premature session closure.
The mux frame format and WebSocket subprotocol are unchanged.

In `websock-mux-proto`, `Frame::encode()` and `Frame::encoded_len()` now
return `Result`. Use `?` to propagate out-of-range values. The native async
`VarInt::read` and `VarInt::write` methods now return `std::io::Result`.
On native targets, `crypto::sha256` returns an error if the configured provider
lacks a SHA-256 cipher suite.

## License

Licensed under either the [MIT license](https://github.com/foctal/websock/blob/main/LICENSE-MIT) or the [Apache License, Version 2.0](https://github.com/foctal/websock/blob/main/LICENSE-APACHE), at your option.
