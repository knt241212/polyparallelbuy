//! Optimized orderbook manager for storing and managing live orderbook data
//!
//! This module provides a high-performance, memory-only orderbook storage system
//! that handles both full snapshots (book events) and incremental updates (price_change events).

use crate::models::{BookMessage, PriceChangeMessage};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, trace};

/// Price level entry in the orderbook
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PriceLevel {
    pub price: Decimal,
    pub size: Decimal,
}

/// Side of the orderbook (bids or asks)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderbookSide {
    Bid,
    Ask,
}

impl std::fmt::Display for OrderbookSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OrderbookSide::Bid => write!(f, "BID"),
            OrderbookSide::Ask => write!(f, "ASK"),
        }
    }
}

/// Single asset orderbook (one side of a market)
#[derive(Debug, Clone)]
pub struct AssetOrderbook {
    pub asset_id: String,
    pub market: String,
    // BTreeMap maintains sorted order (ascending by price)
    // For bids: we use next_back() to get highest price (last in ascending order)
    // For asks: we use next() to get lowest price (first in ascending order)
    // Key: price, Value: size
    pub bids: BTreeMap<Decimal, Decimal>,
    pub asks: BTreeMap<Decimal, Decimal>,
    pub timestamp: Option<String>,
    pub hash: Option<String>,
}

impl AssetOrderbook {
    /// Create a new empty orderbook for an asset
    pub fn new(asset_id: String, market: String) -> Self {
        Self {
            asset_id,
            market,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            timestamp: None,
            hash: None,
        }
    }

    /// Update orderbook from a book message (full snapshot)
    pub fn update_from_book(&mut self, book: &BookMessage) {
        self.timestamp = Some(book.timestamp.clone());
        self.hash = Some(book.hash.clone());

        // Clear existing data - book message replaces entire orderbook
        self.bids.clear();
        self.asks.clear();

        // Insert all bids (BTreeMap will sort ascending, we use next_back() for best bid)
        for entry in &book.bids {
            self.bids.insert(entry.price, entry.size);
        }

        // Insert all asks (BTreeMap will sort ascending, we use next() for best ask)
        for entry in &book.asks {
            self.asks.insert(entry.price, entry.size);
        }

        trace!(
            "Updated orderbook for asset {}: {} bids, {} asks",
            self.asset_id,
            self.bids.len(),
            self.asks.len()
        );
    }

    /// Update orderbook from price change (incremental update)
    /// Only updates the specific price level - does not replace entire orderbook
    /// BTreeMap automatically maintains sorted order after insert/remove
    pub fn update_from_price_change(&mut self, price_change: &crate::models::PriceChange) {
        let price: Decimal = price_change.price.parse().unwrap_or_else(|e| {
            tracing::warn!("Failed to parse price '{}': {}", price_change.price, e);
            Decimal::ZERO
        });
        let size: Decimal = price_change.size.parse().unwrap_or_else(|e| {
            tracing::warn!("Failed to parse size '{}': {}", price_change.size, e);
            Decimal::ZERO
        });

        let side = if price_change.side == "BUY" {
            OrderbookSide::Bid
        } else {
            OrderbookSide::Ask
        };

        match side {
            OrderbookSide::Bid => {
                if size == Decimal::ZERO {
                    self.bids.remove(&price);
                } else {
                    self.bids.insert(price, size);
                }
            }
            OrderbookSide::Ask => {
                if size == Decimal::ZERO {
                    self.asks.remove(&price);
                } else {
                    self.asks.insert(price, size);
                }
            }
        }

        trace!(
            "Price change update for asset {}: {} {} @ {}",
            self.asset_id,
            side,
            size,
            price
        );
    }

    /// Get best bid price
    pub fn best_bid(&self) -> Option<Decimal> {
        self.bids.keys().next_back().copied() // Highest bid (last in ascending order)
    }

    /// Get best ask price
    pub fn best_ask(&self) -> Option<Decimal> {
        self.asks.keys().next().copied() // Lowest ask (first in ascending order)
    }

    /// Get best bid size
    pub fn best_bid_size(&self) -> Option<Decimal> {
        self.best_bid()
            .and_then(|price| self.bids.get(&price).copied())
    }

    /// Get best ask size
    pub fn best_ask_size(&self) -> Option<Decimal> {
        self.best_ask()
            .and_then(|price| self.asks.get(&price).copied())
    }

    /// Get spread (best_ask - best_bid)
    pub fn spread(&self) -> Option<Decimal> {
        match (self.best_ask(), self.best_bid()) {
            (Some(ask), Some(bid)) => Some(ask - bid),
            _ => None,
        }
    }

    /// Get mid price ((best_ask + best_bid) / 2)
    pub fn mid_price(&self) -> Option<Decimal> {
        match (self.best_ask(), self.best_bid()) {
            (Some(ask), Some(bid)) => Some((ask + bid) / Decimal::from(2)),
            _ => None,
        }
    }

    /// Get total liquidity on bids up to a certain price
    pub fn bid_liquidity_up_to(&self, price: Decimal) -> Decimal {
        self.bids.range(..=price).map(|(_, size)| *size).sum()
    }

    /// Get total liquidity on asks up to a certain price
    pub fn ask_liquidity_up_to(&self, price: Decimal) -> Decimal {
        self.asks.range(..=price).map(|(_, size)| *size).sum()
    }
}

/// Orderbook manager for multiple markets/assets
///
/// Thread-safe, memory-only storage optimized for fast lookups and updates.
/// Uses BTreeMap for O(log n) insertions/deletions while maintaining sorted order.
#[derive(Debug, Clone)]
pub struct OrderbookManager {
    // Key: asset_id, Value: AssetOrderbook
    orderbooks: Arc<RwLock<BTreeMap<String, AssetOrderbook>>>,
}

impl OrderbookManager {
    /// Create a new orderbook manager
    pub fn new() -> Self {
        Self {
            orderbooks: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    /// Process a book message (full snapshot)
    pub async fn process_book(&self, book: &BookMessage) {
        let mut orderbooks = self.orderbooks.write().await;

        let orderbook = orderbooks
            .entry(book.asset_id.clone())
            .or_insert_with(|| AssetOrderbook::new(book.asset_id.clone(), book.market.clone()));

        orderbook.update_from_book(book);

        debug!(
            "Processed book message for asset {} (market: {})",
            book.asset_id, book.market
        );
    }

    /// Process a price change message (incremental update)
    pub async fn process_price_change(&self, price_change: &PriceChangeMessage) {
        let mut orderbooks = self.orderbooks.write().await;

        for change in &price_change.price_changes {
            // Get or create orderbook for this asset
            let orderbook = orderbooks
                .entry(change.asset_id.clone())
                .or_insert_with(|| {
                    AssetOrderbook::new(change.asset_id.clone(), price_change.market.clone())
                });

            orderbook.update_from_price_change(change);
        }

        debug!(
            "Processed price_change message for market {} ({} changes)",
            price_change.market,
            price_change.price_changes.len()
        );
    }

    /// Get orderbook for a specific asset
    pub async fn get_orderbook(&self, asset_id: &str) -> Option<AssetOrderbook> {
        let orderbooks = self.orderbooks.read().await;
        orderbooks.get(asset_id).cloned()
    }

    /// Get all orderbooks for a market (by market condition ID)
    pub async fn get_market_orderbooks(&self, market: &str) -> Vec<AssetOrderbook> {
        let orderbooks = self.orderbooks.read().await;
        orderbooks
            .values()
            .filter(|ob| ob.market == market)
            .cloned()
            .collect()
    }

    /// Get best bid/ask for an asset
    pub async fn get_best_prices(
        &self,
        asset_id: &str,
    ) -> Option<(Option<Decimal>, Option<Decimal>)> {
        let orderbooks = self.orderbooks.read().await;
        orderbooks
            .get(asset_id)
            .map(|ob| (ob.best_bid(), ob.best_ask()))
    }

    /// Get spread for an asset
    pub async fn get_spread(&self, asset_id: &str) -> Option<Decimal> {
        let orderbooks = self.orderbooks.read().await;
        orderbooks.get(asset_id).and_then(|ob| ob.spread())
    }

    /// Get mid price for an asset
    pub async fn get_mid_price(&self, asset_id: &str) -> Option<Decimal> {
        let orderbooks = self.orderbooks.read().await;
        orderbooks.get(asset_id).and_then(|ob| ob.mid_price())
    }

    /// Get all tracked asset IDs
    pub async fn get_asset_ids(&self) -> Vec<String> {
        let orderbooks = self.orderbooks.read().await;
        orderbooks.keys().cloned().collect()
    }

    /// Get number of tracked assets
    pub async fn len(&self) -> usize {
        let orderbooks = self.orderbooks.read().await;
        orderbooks.len()
    }

    /// Check if orderbook is empty
    pub async fn is_empty(&self) -> bool {
        let orderbooks = self.orderbooks.read().await;
        orderbooks.is_empty()
    }

    /// Remove an asset's orderbook
    pub async fn remove_asset(&self, asset_id: &str) {
        let mut orderbooks = self.orderbooks.write().await;
        orderbooks.remove(asset_id);
    }

    /// Clear all orderbooks
    pub async fn clear(&self) {
        let mut orderbooks = self.orderbooks.write().await;
        orderbooks.clear();
    }
}

impl Default for OrderbookManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[tokio::test]
    async fn test_orderbook_manager() {
        let manager = OrderbookManager::new();

        // Create a book message
        let book = BookMessage {
            event_type: "book".to_string(), // Set manually for test, normally handled by enum tag
            asset_id: "test-asset".to_string(),
            market: "test-market".to_string(),
            timestamp: "1234567890".to_string(),
            hash: "0x123".to_string(),
            bids: vec![
                crate::models::OrderSummary {
                    price: dec!(0.48),
                    size: dec!(30.0),
                },
                crate::models::OrderSummary {
                    price: dec!(0.49),
                    size: dec!(20.0),
                },
            ],
            asks: vec![
                crate::models::OrderSummary {
                    price: dec!(0.52),
                    size: dec!(25.0),
                },
                crate::models::OrderSummary {
                    price: dec!(0.53),
                    size: dec!(60.0),
                },
            ],
        };

        manager.process_book(&book).await;

        let orderbook = manager.get_orderbook("test-asset").await.unwrap();
        assert_eq!(orderbook.best_bid(), Some(dec!(0.49)));
        assert_eq!(orderbook.best_ask(), Some(dec!(0.52)));
        assert_eq!(orderbook.spread(), Some(dec!(0.03)));
    }
}
