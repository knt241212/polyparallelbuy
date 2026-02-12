//! Polymarket SDK - API and WebSocket client for Polymarket
//!
//! This crate provides a high-level interface for interacting with Polymarket's
//! REST API and WebSocket streams.

pub mod error;
pub mod gamma;
pub mod models;
pub mod orderbook;
pub mod websocket;

pub use error::{Error, Result};
pub use gamma::GammaClient;
pub use models::{
    BookMessage, PriceChangeMessage, WebSocketMessage,
};
pub use orderbook::{AssetOrderbook, OrderbookManager, OrderbookSide};
pub use websocket::WebSocketClient;
