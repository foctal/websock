//! Browser mux client.

use crate::{Limits, Session};
use websock_proto::{ConnectOptions, Result};

/// Reusable browser WebSocket mux client created by [`crate::ClientBuilder`].
#[derive(Debug, Clone)]
pub struct Client {
    pub(crate) opts: ConnectOptions,
    pub(crate) limits: Limits,
}

impl Client {
    /// Return a reference to the configured connection options.
    pub fn options(&self) -> &ConnectOptions {
        &self.opts
    }

    /// Establish a browser WebSocket connection and create a mux [`Session`].
    pub async fn connect(&self, url: &str) -> Result<Session> {
        self.limits.validate()?;
        let mut opts = self.opts.clone();
        opts.limits.validate()?;
        opts.limits.max_message_size = opts
            .limits
            .max_message_size
            .min(self.limits.max_ws_message_size);
        opts.limits.max_frame_size = opts.limits.max_frame_size.min(opts.limits.max_message_size);
        let conn = websock_wasm::connect(url, opts).await?;
        if conn.negotiated_subprotocol() != Some(websock_mux_proto::SUBPROTOCOL) {
            return Err(websock_proto::Error::Protocol(
                "mux subprotocol was not negotiated".into(),
            ));
        }
        Session::new(conn, self.limits.clone())
    }
}
