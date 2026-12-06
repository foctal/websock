use futures_util::{SinkExt, StreamExt};
use websock::{ClientBuilder, Message};

pub async fn run_conn_demo(url: &str, log: impl Fn(&str)) -> websock::Result<()> {
    log("[conn demo] start");

    let client = ClientBuilder::new().build();

    log(&format!("[conn demo] Connecting to server at {url}..."));
    log(&format!(
        "[conn demo] Using WebSocket options: {:?}",
        client.options()
    ));

    let mut conn = client.connect(url).await?;

    conn.send(Message::Text("hello from wasm".into())).await?;

    let msg = conn.recv().await?;
    log(&format!("[conn demo] got: {msg:?}"));

    conn.close().await?;
    log("[conn demo] done");
    Ok(())
}

pub async fn run_split_demo(url: &str, log: impl Fn(&str)) -> websock::Result<()> {
    log("[split demo] start");

    let client = ClientBuilder::new().build();

    log(&format!("[split demo] Connecting to server at {url}..."));
    log(&format!(
        "[split demo] Using WebSocket options: {:?}",
        client.options()
    ));

    let conn = client.connect(url).await?;
    let (mut sink, mut stream) = websock::stream::split(conn);

    sink.send(Message::Text("hello from wasm split".into()))
        .await?;

    let msg = stream.next().await.ok_or(websock::Error::Closed)??;

    log(&format!("[split demo] got: {msg:?}"));
    log("[split demo] done");
    Ok(())
}
