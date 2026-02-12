//! WebSocket client for Polymarket real-time data

use crate::{models::WebSocketMessage, Error, Result};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info};
use std::sync::Arc;
use tokio::sync::Notify;

/// WebSocket client for Polymarket streams
pub struct WebSocketClient {
    url: String,
}

impl WebSocketClient {
    /// Create a new WebSocket client with default Polymarket URL
    pub fn new() -> Self {
        Self::with_url("wss://ws-subscriptions-clob.polymarket.com".to_string())
    }

    /// Create a new WebSocket client with custom URL
    pub fn with_url(url: String) -> Self {
        Self { url }
    }

    /// Connect to the WebSocket and subscribe to market channel using asset IDs (token IDs)
    ///
    /// According to Polymarket docs: https://docs.polymarket.com/quickstart/websocket/WSS-Quickstart
    /// The market channel subscription uses `assets_ids` field, not `market` IDs
    pub async fn connect(
        &self,
        asset_ids: Vec<String>,
    ) -> Result<tokio::sync::mpsc::Receiver<WebSocketMessage>> {
        // Connect to /ws/market endpoint
        let ws_url = format!("{}/ws/market", self.url);
        let (ws_stream, _) = connect_async(&ws_url)
            .await
            .map_err(|e| Error::Connection(format!("Failed to connect: {}", e)))?;

        info!("Connected to WebSocket: {}", ws_url);

        let (mut write, mut read) = ws_stream.split();

        // Initial subscription message format: {"assets_ids": [...], "type": "market"}
        let subscribe_msg = serde_json::json!({
            "assets_ids": asset_ids,
            "type": "market"
        });

        info!("Subscribing to {} asset IDs", asset_ids.len());
        if let Err(e) = write.send(Message::Text(subscribe_msg.to_string())).await {
            error!("Failed to send subscribe message: {}", e);
            return Err(Error::Connection(format!("Subscribe failed: {}", e)));
        }

        // Use a very large buffer to handle message bursts without dropping messages
        // 10000 messages should handle bursts even during slow processing periods
        let (tx, rx) = tokio::sync::mpsc::channel(10000);
        
        let shutdown_notify = Arc::new(Notify::new());
        let shutdown_notify_ping = shutdown_notify.clone();

        // Spawn task to trigger PING every 10 seconds (required by Polymarket)
        // Reduce interval slightly to 9 seconds to be more proactive
        let (ping_tx, mut ping_rx) = tokio::sync::mpsc::channel::<()>(10);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(9));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        if ping_tx.send(()).await.is_err() {
                            break;
                        }
                    }
                    _ = shutdown_notify_ping.notified() => {
                        debug!("Ping task received shutdown signal");
                        break;
                    }
                }
            }
        });

        // Spawn task to handle incoming messages and send pings
        tokio::spawn(async move {
            let mut consecutive_errors = 0u32;
            const MAX_CONSECUTIVE_ERRORS: u32 = 5; // Exit after 5 consecutive errors
            
            loop {
                tokio::select! {
                    // Handle ping timer
                    _ = ping_rx.recv() => {
                        if let Err(e) = write.send(Message::Text("PING".to_string())).await {
                            error!("Failed to send PING: {}", e);
                            consecutive_errors += 1;
                            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                error!("Too many consecutive errors sending PING, closing connection");
                                break;
                            }
                            // Don't break on single ping failure, wait a bit and continue
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        } else {
                            consecutive_errors = 0; // Reset on success
                            debug!("Sent PING");
                        }
                    }
                    // Handle incoming messages
                    msg = read.next() => {
                        match msg {
                            Some(Ok(Message::Text(text))) => {
                                consecutive_errors = 0; // Reset on successful message
                                // Skip PING/PONG messages (we handle them separately)
                                if text == "PING" || text == "PONG" {
                                    debug!("Received keep-alive: {}", text);
                                    continue;
                                }
                                debug!("Received message: {}", text);

                                // Parse message - handle both array and single object formats
                                let messages: Vec<WebSocketMessage> = {
                                    // Try parsing as array first
                                    if let Ok(msgs) = serde_json::from_str::<Vec<serde_json::Value>>(&text) {
                                        // Process each message in the array
                                        msgs.into_iter()
                                            .filter_map(|val| {
                                                // Try to parse as WebSocketMessage with event_type
                                                if let Ok(mut msg) = serde_json::from_value::<WebSocketMessage>(val.clone()) {
                                                    // Set event_type in the struct based on the enum variant
                                                    match &mut msg {
                                                        WebSocketMessage::Book(book) => {
                                                            book.event_type = "book".to_string();
                                                        }
                                                        WebSocketMessage::PriceChange(pc) => {
                                                            pc.event_type = "price_change".to_string();
                                                        }
                                                        WebSocketMessage::TickSizeChange(tsc) => {
                                                            tsc.event_type = "tick_size_change".to_string();
                                                        }
                                                        WebSocketMessage::LastTradePrice(ltp) => {
                                                            ltp.event_type = "last_trade_price".to_string();
                                                        }
                                                        WebSocketMessage::UserTrade(trade) => {
                                                            trade.event_type = "trade".to_string();
                                                        }
                                                        WebSocketMessage::UserOrder(order) => {
                                                            order.event_type = "order".to_string();
                                                        }
                                                    }
                                                    Some(msg)
                                                } else {
                                                    // If no event_type, try to infer from structure
                                                    // Check if it's a book message (has bids/asks)
                                                    if val.get("bids").is_some() && val.get("asks").is_some() {
                                                        // It's a book message without event_type
                                                        if let Ok(mut book) = serde_json::from_value::<crate::models::BookMessage>(val) {
                                                            book.event_type = "book".to_string();
                                                            Some(WebSocketMessage::Book(book))
                                                        } else {
                                                            None
                                                        }
                                                    } else if val.get("price_changes").is_some() {
                                                        // It's a price_change message
                                                        if let Ok(mut pc) = serde_json::from_value::<crate::models::PriceChangeMessage>(val) {
                                                            pc.event_type = "price_change".to_string();
                                                            Some(WebSocketMessage::PriceChange(pc))
                                                        } else {
                                                            None
                                                        }
                                                    } else {
                                                        None
                                                    }
                                                }
                                            })
                                            .collect()
                                    } else {
                                        // Try parsing as single object
                                        match serde_json::from_str::<WebSocketMessage>(&text) {
                                            Ok(mut msg) => {
                                                // Set event_type in the struct based on the enum variant
                                                match &mut msg {
                                                    WebSocketMessage::Book(book) => {
                                                        book.event_type = "book".to_string();
                                                    }
                                                    WebSocketMessage::PriceChange(pc) => {
                                                        pc.event_type = "price_change".to_string();
                                                    }
                                                    WebSocketMessage::TickSizeChange(tsc) => {
                                                        tsc.event_type = "tick_size_change".to_string();
                                                    }
                                                    WebSocketMessage::LastTradePrice(ltp) => {
                                                        ltp.event_type = "last_trade_price".to_string();
                                                    }
                                                    WebSocketMessage::UserTrade(trade) => {
                                                        trade.event_type = "trade".to_string();
                                                    }
                                                    WebSocketMessage::UserOrder(order) => {
                                                        order.event_type = "order".to_string();
                                                    }
                                                }
                                                vec![msg]
                                            },
                                            Err(_) => {
                                                // Try to infer type from structure
                                                if let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) {
                                                    if val.get("bids").is_some() && val.get("asks").is_some() {
                                                        if let Ok(mut book) = serde_json::from_value::<crate::models::BookMessage>(val) {
                                                            book.event_type = "book".to_string();
                                                            vec![WebSocketMessage::Book(book)]
                                                        } else {
                                                            vec![]
                                                        }
                                                    } else if val.get("price_changes").is_some() {
                                                        if let Ok(mut pc) = serde_json::from_value::<crate::models::PriceChangeMessage>(val) {
                                                            pc.event_type = "price_change".to_string();
                                                            vec![WebSocketMessage::PriceChange(pc)]
                                                        } else {
                                                            vec![]
                                                        }
                                                    } else {
                                                        vec![]
                                                    }
                                                } else {
                                                    vec![]
                                                }
                                            }
                                        }
                                    }
                                };

                                // Send all parsed messages (use send to ensure no messages are dropped)
                                // The large buffer (10000) should handle bursts, and blocking here is acceptable
                                // as it ensures we don't lose any messages
                                for ws_msg in messages {
                                    if tx.send(ws_msg).await.is_err() {
                                        debug!("Receiver dropped, shutting down WebSocket handler");
                                        shutdown_notify.notify_waiters();
                                        return; // Exit the entire task, not just break from inner loop
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(data))) => {
                                consecutive_errors = 0; // Reset on successful ping
                                debug!("Received ping, sending pong");
                                if let Err(e) = write.send(Message::Pong(data)).await {
                                    error!("Failed to send pong: {}", e);
                                    consecutive_errors += 1;
                                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                        error!("Too many consecutive errors, closing connection");
                                        break;
                                    }
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {
                                consecutive_errors = 0; // Reset on successful pong
                                debug!("Received pong");
                            }
                            Some(Ok(Message::Close(close_frame))) => {
                                if let Some(frame) = close_frame {
                                    info!("WebSocket closed by server: code={}, reason={:?}", frame.code, frame.reason);
                                } else {
                                    info!("WebSocket closed by server");
                                }
                                break;
                            }
                            Some(Err(e)) => {
                                consecutive_errors += 1;
                                error!("WebSocket error ({} consecutive): {}", consecutive_errors, e);
                                if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                    error!("Too many consecutive WebSocket errors, closing connection");
                                    break;
                                }
                                // Wait a bit before continuing to avoid tight error loop
                                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                            }
                            None => {
                                info!("WebSocket stream ended (connection closed)");
                                break;
                            }
                            _ => {}
                        }
                    }
                }
            }
            info!("WebSocket handler task ending, notifying shutdown");
            shutdown_notify.notify_waiters();
        });

        Ok(rx)
    }

    /// Connect to the WebSocket User Channel to receive order and trade updates
    ///
    /// According to Polymarket docs: https://docs.polymarket.com/developers/CLOB/websocket/user-channel
    /// The user channel requires API key authentication with apiKey, secret, and passphrase
    pub async fn connect_user_channel(
        &self,
        api_key: String,
        secret: String,
        passphrase: String,
    ) -> Result<tokio::sync::mpsc::Receiver<WebSocketMessage>> {
        // Connect to /ws/user endpoint
        let ws_url = format!("{}/ws/user", self.url);
        let (ws_stream, _) = connect_async(&ws_url)
            .await
            .map_err(|e| Error::Connection(format!("Failed to connect: {}", e)))?;

        info!("Connected to WebSocket User Channel: {}", ws_url);

        let (mut write, mut read) = ws_stream.split();

        // Subscription message format: {"type": "user", "auth": {"apiKey": "...", "secret": "...", "passphrase": "..."}}
        let subscribe_msg = serde_json::json!({
            "type": "user",
            "auth": {
                "apiKey": api_key,
                "secret": secret,
                "passphrase": passphrase
            }
        });

        info!("Subscribing to User Channel");
        if let Err(e) = write.send(Message::Text(subscribe_msg.to_string())).await {
            error!("Failed to send subscribe message: {}", e);
            return Err(Error::Connection(format!("Subscribe failed: {}", e)));
        }

        // Use a large buffer to handle message bursts
        let (tx, rx) = tokio::sync::mpsc::channel(10000);
        
        let shutdown_notify = Arc::new(Notify::new());
        let shutdown_notify_ping = shutdown_notify.clone();

        // Spawn task to trigger PING every 9 seconds (required by Polymarket)
        let (ping_tx, mut ping_rx) = tokio::sync::mpsc::channel::<()>(10);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(9));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        if ping_tx.send(()).await.is_err() {
                            break;
                        }
                    }
                    _ = shutdown_notify_ping.notified() => {
                        debug!("Ping task received shutdown signal");
                        break;
                    }
                }
            }
        });

        // Spawn task to handle incoming messages and send pings
        tokio::spawn(async move {
            let mut consecutive_errors = 0u32;
            const MAX_CONSECUTIVE_ERRORS: u32 = 5;
            
            loop {
                tokio::select! {
                    // Handle ping timer
                    _ = ping_rx.recv() => {
                        if let Err(e) = write.send(Message::Text("PING".to_string())).await {
                            error!("Failed to send PING: {}", e);
                            consecutive_errors += 1;
                            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                error!("Too many consecutive errors sending PING, closing connection");
                                break;
                            }
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        } else {
                            consecutive_errors = 0;
                            debug!("Sent PING");
                        }
                    }
                    // Handle incoming messages
                    msg = read.next() => {
                        match msg {
                            Some(Ok(Message::Text(text))) => {
                                consecutive_errors = 0;
                                // Skip PING/PONG messages
                                if text == "PING" || text == "PONG" {
                                    debug!("Received keep-alive: {}", text);
                                    continue;
                                }
                                debug!("Received message: {}", text);

                                // Parse message - user channel can send single objects or arrays
                                let messages: Vec<WebSocketMessage> = {
                                    // Try parsing as array first
                                    if let Ok(msgs) = serde_json::from_str::<Vec<serde_json::Value>>(&text) {
                                        msgs.into_iter()
                                            .filter_map(|val| {
                                                if let Ok(mut msg) = serde_json::from_value::<WebSocketMessage>(val.clone()) {
                                                    match &mut msg {
                                                        WebSocketMessage::UserTrade(trade) => {
                                                            trade.event_type = "trade".to_string();
                                                        }
                                                        WebSocketMessage::UserOrder(order) => {
                                                            order.event_type = "order".to_string();
                                                        }
                                                        _ => {}
                                                    }
                                                    Some(msg)
                                                } else {
                                                    None
                                                }
                                            })
                                            .collect()
                                    } else {
                                        // Try parsing as single object
                                        match serde_json::from_str::<WebSocketMessage>(&text) {
                                            Ok(mut msg) => {
                                                match &mut msg {
                                                    WebSocketMessage::UserTrade(trade) => {
                                                        trade.event_type = "trade".to_string();
                                                    }
                                                    WebSocketMessage::UserOrder(order) => {
                                                        order.event_type = "order".to_string();
                                                    }
                                                    _ => {}
                                                }
                                                vec![msg]
                                            },
                                            Err(_) => {
                                                vec![]
                                            }
                                        }
                                    }
                                };

                                // Send all parsed messages
                                for ws_msg in messages {
                                    if tx.send(ws_msg).await.is_err() {
                                        debug!("Receiver dropped, shutting down WebSocket handler");
                                        shutdown_notify.notify_waiters();
                                        return;
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(data))) => {
                                consecutive_errors = 0;
                                debug!("Received ping, sending pong");
                                if let Err(e) = write.send(Message::Pong(data)).await {
                                    error!("Failed to send pong: {}", e);
                                    consecutive_errors += 1;
                                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                        error!("Too many consecutive errors, closing connection");
                                        break;
                                    }
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {
                                consecutive_errors = 0;
                                debug!("Received pong");
                            }
                            Some(Ok(Message::Close(close_frame))) => {
                                if let Some(frame) = close_frame {
                                    info!("WebSocket closed by server: code={}, reason={:?}", frame.code, frame.reason);
                                } else {
                                    info!("WebSocket closed by server");
                                }
                                break;
                            }
                            Some(Err(e)) => {
                                consecutive_errors += 1;
                                error!("WebSocket error ({} consecutive): {}", consecutive_errors, e);
                                if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                    error!("Too many consecutive WebSocket errors, closing connection");
                                    break;
                                }
                                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                            }
                            None => {
                                info!("WebSocket stream ended (connection closed)");
                                break;
                            }
                            _ => {}
                        }
                    }
                }
            }
            info!("WebSocket handler task ending, notifying shutdown");
            shutdown_notify.notify_waiters();
        });

        Ok(rx)
    }
}

impl Default for WebSocketClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore] // Requires network access
    async fn test_websocket_client_creation() {
        let client = WebSocketClient::new();
        assert!(!client.url.is_empty());
    }
}
