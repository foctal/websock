//! Protocol-level primitives shared across websock transports.

#![warn(missing_docs)]

mod error;
mod message;
mod options;
mod transport;

pub use bytes::Bytes;
pub use error::{BoxError, Error, Result};
pub use message::{CloseFrame, Message};
pub use options::{ConnectOptions, ServerOptions, WebSocketLimits, default_ws_alpn};
pub use transport::{LocalBoxFuture, WebSocketConnection};
