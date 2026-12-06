//! Sink/Stream split helpers for Tokio Tungstenite connections.

use crate::Connection;
use crate::connection::map_tungstenite_err;
use futures_core::Stream;
use futures_sink::Sink;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite as tt;
use tokio_util::sync::{CancellationToken, DropGuard, PollSender};
use websock_proto::{Error, Message, Result};

#[derive(Debug)]
enum WriterCmd {
    /// Send a text or binary message.
    Msg(Message, oneshot::Sender<Result<()>>),
    /// Close the underlying WebSocket.
    Close(Option<oneshot::Sender<Result<()>>>),
}

/// Sender side (Sink).
pub struct ConnectionSink {
    _lifetime: Arc<DropGuard>,
    tx: PollSender<WriterCmd>,
    completion: Option<oneshot::Receiver<Result<()>>>,
    /// Track closure to keep close idempotent.
    closed: bool,
}

impl ConnectionSink {
    /// Create a sink backed by the writer command channel.
    fn new(tx: mpsc::Sender<WriterCmd>, lifetime: Arc<DropGuard>) -> Self {
        Self {
            _lifetime: lifetime,
            tx: PollSender::new(tx),
            completion: None,
            closed: false,
        }
    }
}

impl Sink<Message> for ConnectionSink {
    type Error = Error;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        let this = self.get_mut();
        if this.closed {
            return Poll::Ready(Err(Error::Closed));
        }
        this.tx.poll_reserve(cx).map_err(|_| Error::Closed)
    }

    fn start_send(self: Pin<&mut Self>, item: Message) -> std::result::Result<(), Self::Error> {
        let this = self.get_mut();
        if this.closed {
            return Err(Error::Closed);
        }
        let (ack, completion) = oneshot::channel();
        this.tx
            .send_item(WriterCmd::Msg(item, ack))
            .map_err(|_| Error::Closed)?;
        this.completion = Some(completion);
        Ok(())
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        let this = self.get_mut();
        if let Some(completion) = &mut this.completion {
            let result = ready!(Pin::new(completion).poll(cx));
            this.completion = None;
            return Poll::Ready(result.unwrap_or(Err(Error::Closed)));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        if self.closed {
            return Poll::Ready(Ok(()));
        }
        ready!(self.tx.poll_reserve(cx)).map_err(|_| Error::Closed)?;
        let (ack, completion) = oneshot::channel();
        self.tx
            .send_item(WriterCmd::Close(Some(ack)))
            .map_err(|_| Error::Closed)?;
        self.closed = true;
        self.completion = Some(completion);
        self.poll_flush(cx)
    }
}

/// Receiver side (Stream).
pub struct ConnectionStream {
    _lifetime: Arc<DropGuard>,
    rx: mpsc::Receiver<Result<Message>>,
    terminated: bool,
}

impl ConnectionStream {
    /// Create a stream backed by the reader channel.
    fn new(rx: mpsc::Receiver<Result<Message>>, lifetime: Arc<DropGuard>) -> Self {
        Self {
            _lifetime: lifetime,
            rx,
            terminated: false,
        }
    }
}

impl Stream for ConnectionStream {
    type Item = Result<Message>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.terminated {
            return Poll::Ready(None);
        }

        match Pin::new(&mut this.rx).poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.terminated = true;
                Poll::Ready(None)
            }
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
        }
    }
}

/// Split a connection into sink and stream halves.
pub fn split<S>(conn: Connection<S>) -> (ConnectionSink, ConnectionStream)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    use futures_util::{SinkExt, StreamExt};
    // Command queue for the writer task.
    let (tx_cmd, mut rx_cmd) = mpsc::channel::<WriterCmd>(64);
    // Queue from the reader task back to the application.
    let (tx_msg, rx_msg) = mpsc::channel::<Result<Message>>(64);

    // Split the WebSocket stream using futures_util's split helper.
    let (mut ws_writer, mut ws_reader) = conn.ws.split();

    let cancel = CancellationToken::new();
    let lifetime = Arc::new(cancel.clone().drop_guard());
    let writer = async move {
        while let Some(cmd) = rx_cmd.recv().await {
            match cmd {
                WriterCmd::Msg(m, ack) => {
                    let tmsg = match m {
                        Message::Text(s) => tt::Message::Text(s.into()),
                        Message::Binary(b) => tt::Message::Binary(b),
                    };
                    let result = ws_writer.send(tmsg).await.map_err(map_tungstenite_err);
                    let failed = result.is_err();
                    let _ = ack.send(result);
                    if failed {
                        return;
                    }
                }
                WriterCmd::Close(ack) => {
                    let result = ws_writer.close().await.map_err(map_tungstenite_err);
                    if let Some(ack) = ack {
                        let _ = ack.send(result);
                    }
                    return;
                }
            }
        }
        let _ = ws_writer.close().await;
    };

    tokio::spawn(async move {
        // Drain ready writes on drop and release a blocked socket once both
        // application handles are gone.
        tokio::select! {
            biased;
            _ = writer => {}
            _ = cancel.cancelled() => {}
        }
    });

    // Reader task.
    let writer = tx_cmd.downgrade();
    tokio::spawn(async move {
        use futures_util::StreamExt;

        loop {
            let item = tokio::select! {
                item = ws_reader.next() => item,
                _ = tx_msg.closed() => break,
            };
            let item = match item {
                None => break,
                Some(Err(e)) => {
                    let _ = tx_msg.send(Err(map_tungstenite_err(e))).await;
                    break;
                }
                Some(Ok(m)) => m,
            };

            match item {
                // The next read flushes tungstenite's automatic pong.
                tt::Message::Ping(_) | tt::Message::Pong(_) => continue,
                tt::Message::Text(s) => {
                    if tx_msg.send(Ok(Message::Text(s.to_string()))).await.is_err() {
                        break;
                    }
                }
                tt::Message::Binary(b) => {
                    if tx_msg.send(Ok(Message::Binary(b))).await.is_err() {
                        break;
                    }
                }
                tt::Message::Close(_) => {
                    if let Some(writer) = writer.upgrade() {
                        let _ = writer.send(WriterCmd::Close(None)).await;
                    }
                    let _ = tx_msg.send(Err(Error::Closed)).await;
                    break;
                }
                _ => {
                    let _ = tx_msg
                        .send(Err(Error::Protocol("unsupported ws message".into())))
                        .await;
                    break;
                }
            }
        }
    });

    (
        ConnectionSink::new(tx_cmd, lifetime.clone()),
        ConnectionStream::new(rx_msg, lifetime),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::SinkExt;
    use std::io;
    use tokio::io::join;

    struct StalledWriter {
        started: Option<oneshot::Sender<()>>,
        _alive: oneshot::Sender<()>,
    }

    impl AsyncWrite for StalledWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            if let Some(started) = self.started.take() {
                let _ = started.send(());
            }
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn dropping_both_halves_releases_a_stalled_transport() {
        let (started, writing) = oneshot::channel();
        let (alive, released) = oneshot::channel();
        let (reader, _peer) = tokio::io::duplex(16);
        let io = join(
            reader,
            StalledWriter {
                started: Some(started),
                _alive: alive,
            },
        );
        let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
            io,
            tt::protocol::Role::Client,
            None,
        )
        .await;
        let addr = ([127, 0, 0, 1], 0).into();
        let (mut sink, stream) = split(Connection {
            ws,
            info: crate::ConnectionInfo {
                peer: addr,
                local: addr,
                is_tls: false,
                subprotocol: None,
            },
            close_frame: None,
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            sink.feed(Message::Text("pending".into())).await.unwrap();
            writing.await.unwrap();
            drop(sink);
            drop(stream);
            assert!(released.await.is_err());
        })
        .await
        .expect("socket must be released");
    }
}
