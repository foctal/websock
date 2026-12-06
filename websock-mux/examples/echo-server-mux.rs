//! Echo server example for the websock mux transport.
//!
//! This server accepts mux sessions and echoes bytes over each bidirectional stream.

use clap::Parser;
use std::path;
use tracing::Level;
use tracing_subscriber::FmtSubscriber;
use websock_mux::{Server, ServerBuilder};

/// Command-line arguments for the echo mux server.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Bind address for the server.
    #[arg(short, long, default_value = "127.0.0.1:9001")]
    addr: std::net::SocketAddr,

    /// Use the certificates at this path, encoded as PEM (enables wss://).
    #[arg(long)]
    tls_cert: Option<path::PathBuf>,

    /// Use the private key at this path, encoded as PEM (enables wss://).
    #[arg(long)]
    tls_key: Option<path::PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing subscriber for logging in this example.
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::DEBUG)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("failed to set global tracing subscriber");

    let args = Args::parse();

    let mut builder = ServerBuilder::new()
        .with_addr(args.addr)
        .with_default_alpn();

    match (&args.tls_cert, &args.tls_key) {
        (Some(cert_path), Some(key_path)) => {
            let cfg =
                websock_mux::TlsServerConfigBuilder::new_with_cert(cert_path, key_path)?.build();
            builder = builder.with_tls_config(cfg);
            tracing::info!("TLS enabled (wss://)");
        }
        (None, None) => {
            tracing::warn!("TLS disabled (ws://). Provide --tls-cert/--tls-key to enable wss://");
        }
        _ => anyhow::bail!("both --tls-cert and --tls-key must be provided together, or neither"),
    }

    let server: Server = builder.build().await?;
    let scheme = if args.tls_cert.is_some() { "wss" } else { "ws" };
    tracing::info!("listening on {} ({}://{})", args.addr, scheme, args.addr);

    loop {
        let session = match server.accept().await {
            Ok(connection) => connection,
            Err(error) => {
                tracing::warn!("accept failed: {error}");
                continue;
            }
        };
        tracing::info!("accepted connection");
        tokio::spawn(async move {
            loop {
                let (send, mut recv) = match session.accept_bi().await {
                    Ok(streams) => streams,
                    Err(_) => break,
                };
                tracing::info!("accepted bidirectional stream");
                tokio::spawn(async move {
                    loop {
                        match recv.read_chunk(1024).await {
                            Ok(Some(chunk)) => {
                                if send.write_buf(chunk).await.is_err() {
                                    return;
                                }
                            }
                            Ok(None) => {
                                let _ = send.finish().await;
                                return;
                            }
                            Err(websock_mux::Error::StreamReset(code)) => {
                                let _ = send.reset(code).await;
                                return;
                            }
                            Err(error) => {
                                tracing::warn!("stream read failed: {error}");
                                return;
                            }
                        }
                    }
                });
            }
        });
    }
}
