pub const DEFAULT_MUX_URL: &str = "ws://localhost:9001";

pub async fn run_mux_bi_demo(url: &str, log: impl Fn(&str)) -> websock::Result<()> {
    log("[mux bi demo] start");

    let client = websock_mux::ClientBuilder::new().build();

    log(&format!(
        "[mux bi demo] Connecting to mux server at {url}..."
    ));
    log(&format!(
        "[mux bi demo] Using WebSocket options: {:?}",
        client.options()
    ));

    let session = client.connect(url).await?;
    let (send, mut recv) = session.open_bi()?;

    send.write(b"hello mux from wasm").await?;
    send.finish().await?;

    let mut buf = vec![0u8; 1024];
    while let Some(n) = recv.read(&mut buf).await? {
        let text = String::from_utf8_lossy(&buf[..n]);
        log(&format!("[mux bi demo] recv: {}", text));
    }

    log("[mux bi demo] done");
    Ok(())
}
