//! Data models for Polymarket API responses

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Market information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Market {
    pub id: String,
    pub question: String,
    pub description: Option<String>,
    pub condition_id: String,
    pub slug: String,
    pub resolution_source: Option<String>,
    pub end_date: Option<DateTime<Utc>>,
    pub liquidity: Decimal,
    pub volume: Decimal,
    pub outcomes: Vec<Outcome>,
}

/// Market outcome (Yes/No or multiple outcomes)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub id: String,
    pub title: String,
    pub price: Decimal,
    pub volume: Decimal,
}

/// Order book data (legacy format, kept for compatibility)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBook {
    pub market_id: String,
    pub bids: Vec<Order>,
    pub asks: Vec<Order>,
}

/// Order entry (legacy format)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub price: Decimal,
    pub size: Decimal,
    pub outcome: String,
}

/// Order summary from Polymarket WebSocket (price, size tuple)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderSummary {
    #[serde(with = "rust_decimal::serde::str")]
    pub price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub size: Decimal,
}

/// Book message from Polymarket WebSocket
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookMessage {
    #[serde(skip_deserializing, default = "default_book_event_type")]
    pub event_type: String, // Set during enum deserialization, preserved in serialization
    #[serde(rename = "asset_id")]
    pub asset_id: String,
    pub market: String,
    pub timestamp: String,
    pub hash: String,
    pub bids: Vec<OrderSummary>,
    #[serde(alias = "sells")] // Accept both "asks" and "sells"
    pub asks: Vec<OrderSummary>,
}

/// Price change entry from Polymarket WebSocket
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceChange {
    #[serde(rename = "asset_id")]
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub side: String, // "BUY" or "SELL"
    pub hash: String,
    #[serde(rename = "best_bid")]
    pub best_bid: String,
    #[serde(rename = "best_ask")]
    pub best_ask: String,
}

/// Price change message from Polymarket WebSocket
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceChangeMessage {
    #[serde(skip_deserializing, default = "default_price_change_event_type")]
    pub event_type: String, // Set during enum deserialization, preserved in serialization
    pub market: String,
    #[serde(rename = "price_changes")]
    pub price_changes: Vec<PriceChange>,
    pub timestamp: String,
}

/// Tick size change message from Polymarket WebSocket
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TickSizeChangeMessage {
    #[serde(skip_deserializing, default = "default_tick_size_change_event_type")]
    pub event_type: String, // Set during enum deserialization, preserved in serialization
    #[serde(rename = "asset_id")]
    pub asset_id: String,
    pub market: String,
    #[serde(rename = "old_tick_size")]
    pub old_tick_size: String,
    #[serde(rename = "new_tick_size")]
    pub new_tick_size: String,
    pub side: String,
    pub timestamp: String,
}

/// Last trade price message from Polymarket WebSocket
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LastTradePriceMessage {
    #[serde(skip_deserializing, default = "default_last_trade_price_event_type")]
    pub event_type: String, // Set during enum deserialization, preserved in serialization
    #[serde(rename = "asset_id")]
    pub asset_id: String,
    pub market: String,
    pub price: String,
    pub side: String,
    pub size: String,
    #[serde(rename = "fee_rate_bps")]
    pub fee_rate_bps: String,
    pub timestamp: String,
    #[serde(rename = "transaction_hash")]
    pub transaction_hash: Option<String>,
}

/// Trade information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade {
    pub id: String,
    pub market_id: String,
    pub outcome: String,
    pub price: Decimal,
    pub size: Decimal,
    pub timestamp: DateTime<Utc>,
    pub taker: String,
    pub maker: String,
}

// Helper functions for default event_type values
fn default_book_event_type() -> String {
    "book".to_string()
}

fn default_price_change_event_type() -> String {
    "price_change".to_string()
}

fn default_tick_size_change_event_type() -> String {
    "tick_size_change".to_string()
}

fn default_last_trade_price_event_type() -> String {
    "last_trade_price".to_string()
}

fn default_order_event_type() -> String {
    "order".to_string()
}

fn default_trade_event_type() -> String {
    "trade".to_string()
}

// ============================================================================
// User Channel Models
// ============================================================================

/// Maker order in a trade
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MakerOrder {
    pub asset_id: String,
    #[serde(rename = "matched_amount")]
    pub matched_amount: String,
    #[serde(rename = "order_id")]
    pub order_id: String,
    pub outcome: String,
    pub owner: String,
    pub price: String,
}

/// Trade message from User Channel WebSocket
/// Emitted when orders are matched and on subsequent status changes
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserTradeMessage {
    #[serde(skip_deserializing, default = "default_trade_event_type")]
    pub event_type: String,
    #[serde(rename = "asset_id")]
    pub asset_id: String,
    pub id: String,
    #[serde(rename = "last_update")]
    pub last_update: String,
    #[serde(rename = "maker_orders")]
    pub maker_orders: Vec<MakerOrder>,
    pub market: String,
    pub matchtime: String,
    pub outcome: String,
    pub owner: String,
    pub price: String,
    pub side: String,
    pub size: String,
    pub status: String,
    #[serde(rename = "taker_order_id")]
    pub taker_order_id: String,
    pub timestamp: String,
    #[serde(rename = "trade_owner")]
    pub trade_owner: String,
    #[serde(rename = "type")]
    pub type_field: String,
}

/// Order message from User Channel WebSocket
/// Emitted when orders are placed, updated, or canceled
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserOrderMessage {
    #[serde(skip_deserializing, default = "default_order_event_type")]
    pub event_type: String,
    #[serde(rename = "asset_id")]
    pub asset_id: String,
    #[serde(rename = "associate_trades")]
    pub associate_trades: Option<Vec<String>>,
    pub id: String,
    pub market: String,
    #[serde(rename = "order_owner")]
    pub order_owner: String,
    #[serde(rename = "original_size")]
    pub original_size: String,
    pub outcome: String,
    pub owner: String,
    pub price: String,
    pub side: String,
    #[serde(rename = "size_matched")]
    pub size_matched: String,
    pub timestamp: String,
    #[serde(rename = "type")]
    pub type_field: String, // PLACEMENT, UPDATE, CANCELLATION
}

/// WebSocket message types from Polymarket market channel and user channel
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type")]
pub enum WebSocketMessage {
    #[serde(rename = "book")]
    Book(BookMessage),
    #[serde(rename = "price_change")]
    PriceChange(PriceChangeMessage),
    #[serde(rename = "tick_size_change")]
    TickSizeChange(TickSizeChangeMessage),
    #[serde(rename = "last_trade_price")]
    LastTradePrice(LastTradePriceMessage),
    #[serde(rename = "trade")]
    UserTrade(UserTradeMessage),
    #[serde(rename = "order")]
    UserOrder(UserOrderMessage),
}

// ============================================================================
// RTDS (Real Time Data Socket) Models
// ============================================================================

/// Crypto price payload from RTDS (Binance source)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CryptoPricePayloadBinance {
    pub symbol: String, // e.g., "solusdt", "btcusdt"
    pub timestamp: u64, // Unix timestamp in milliseconds
    pub value: f64,     // Price value
}

/// Crypto price payload from RTDS (Chainlink source)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CryptoPricePayloadChainlink {
    pub symbol: String, // e.g., "eth/usd", "btc/usd"
    pub timestamp: u64, // Unix timestamp in milliseconds
    pub value: f64,     // Price value
    /// Full accuracy value as a string (for high precision)
    #[serde(rename = "full_accuracy_value")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_accuracy_value: Option<String>,
}

/// RTDS message structure
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RtdsMessage {
    pub topic: String, // e.g., "crypto_prices", "crypto_prices_chainlink", "comments"
    #[serde(rename = "type")]
    pub msg_type: String, // e.g., "update", "reaction_created"
    pub timestamp: u64, // Unix timestamp in milliseconds
    pub payload: serde_json::Value, // Event-specific data
}

/// RTDS subscription request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RtdsSubscription {
    pub topic: String,
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filters: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clob_auth: Option<RtdsClobAuth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gamma_auth: Option<RtdsGammaAuth>,
}

/// CLOB authentication for RTDS
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RtdsClobAuth {
    pub key: String,
    pub secret: String,
    pub passphrase: String,
}

/// Gamma authentication for RTDS
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RtdsGammaAuth {
    pub address: String,
}

/// RTDS subscription action message
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RtdsSubscriptionAction {
    pub action: String, // "subscribe" or "unsubscribe"
    pub subscriptions: Vec<RtdsSubscription>,
}

/// Parsed RTDS crypto price message (Binance)
#[derive(Debug, Clone)]
pub struct RtdsCryptoPriceBinance {
    pub symbol: String,
    pub timestamp: u64,
    pub value: f64,
    pub message_timestamp: u64,
}

/// Parsed RTDS crypto price message (Chainlink)
#[derive(Debug, Clone)]
pub struct RtdsCryptoPriceChainlink {
    pub symbol: String,
    pub timestamp: u64,
    pub value: f64,
    pub message_timestamp: u64,
    /// Full accuracy value as a string (for high precision)
    pub full_accuracy_value: Option<String>,
}

/// Market information from Gamma API (by slug)
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct MarketBySlug {
    pub id: String,
    pub question: Option<String>,
    #[serde(rename = "conditionId")]
    pub condition_id: String,
    pub slug: Option<String>,
    #[serde(rename = "resolutionSource")]
    pub resolution_source: Option<String>,
    #[serde(rename = "endDate")]
    pub end_date: Option<String>,
    #[serde(rename = "startDate")]
    pub start_date: Option<String>,
    pub description: Option<String>,
    pub outcomes: Option<String>,
    #[serde(rename = "outcomePrices")]
    pub outcome_prices: Option<String>,
    pub volume: Option<String>,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    #[serde(rename = "createdAt")]
    pub created_at: Option<String>,
    #[serde(rename = "updatedAt")]
    pub updated_at: Option<String>,
    #[serde(rename = "closedTime")]
    pub closed_time: Option<String>,
    #[serde(rename = "questionID")]
    pub question_id: Option<String>,
    #[serde(rename = "umaEndDate")]
    pub uma_end_date: Option<String>,
    #[serde(rename = "enableOrderBook")]
    pub enable_order_book: Option<bool>,
    #[serde(rename = "orderPriceMinTickSize")]
    pub order_price_min_tick_size: Option<f64>,
    #[serde(rename = "orderMinSize")]
    pub order_min_size: Option<f64>,
    #[serde(rename = "volumeNum")]
    pub volume_num: Option<f64>,
    #[serde(rename = "endDateIso")]
    pub end_date_iso: Option<String>,
    #[serde(rename = "startDateIso")]
    pub start_date_iso: Option<String>,
    #[serde(rename = "clobTokenIds")]
    pub clob_token_ids: Option<String>,
    #[serde(rename = "volumeClob")]
    pub volume_clob: Option<f64>,
}

/// Helper to deserialize numbers (integers or floats) or strings as strings
fn deserialize_number_or_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum NumberOrString {
        Integer(i64),
        Float(f64),
        String(String),
    }

    match Option::<NumberOrString>::deserialize(deserializer)? {
        Some(NumberOrString::Integer(n)) => Ok(Some(n.to_string())),
        Some(NumberOrString::Float(n)) => Ok(Some(n.to_string())),
        Some(NumberOrString::String(s)) => Ok(Some(s)),
        None => Ok(None),
    }
}

/// User activity information from Data API activity endpoint
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct UserActivity {
    #[serde(rename = "proxyWallet", default)]
    pub proxy_wallet: Option<String>,
    #[serde(
        rename = "timestamp",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub timestamp: Option<String>,
    #[serde(rename = "conditionId", default)]
    pub condition_id: Option<String>,
    #[serde(rename = "type", default)]
    pub activity_type: Option<String>,
    #[serde(
        rename = "size",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub size: Option<String>,
    #[serde(
        rename = "usdcSize",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub usdc_size: Option<String>,
    #[serde(rename = "transactionHash", default)]
    pub transaction_hash: Option<String>,
    #[serde(
        rename = "price",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub price: Option<String>,
    #[serde(
        rename = "asset",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub asset: Option<String>,
    #[serde(rename = "side", default)]
    pub side: Option<String>,
    #[serde(
        rename = "outcomeIndex",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub outcome_index: Option<String>,
    #[serde(rename = "title", default)]
    pub title: Option<String>,
    #[serde(rename = "slug", default)]
    pub slug: Option<String>,
    #[serde(rename = "icon", default)]
    pub icon: Option<String>,
    #[serde(rename = "eventSlug", default)]
    pub event_slug: Option<String>,
    #[serde(rename = "outcome", default)]
    pub outcome: Option<String>,
    #[serde(rename = "name", default)]
    pub name: Option<String>,
    #[serde(rename = "pseudonym", default)]
    pub pseudonym: Option<String>,
    #[serde(rename = "bio", default)]
    pub bio: Option<String>,
    #[serde(rename = "profileImage", default)]
    pub profile_image: Option<String>,
    #[serde(rename = "profileImageOptimized", default)]
    pub profile_image_optimized: Option<String>,
}

/// User trade information from Data API
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct UserTrade {
    #[serde(rename = "proxyWallet", default)]
    pub proxy_wallet: Option<String>,
    #[serde(rename = "side", default)]
    pub side: Option<String>,
    #[serde(
        rename = "asset",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub asset: Option<String>,
    #[serde(rename = "conditionId", default)]
    pub condition_id: Option<String>,
    #[serde(
        rename = "size",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub size: Option<String>,
    #[serde(
        rename = "usdcSize",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub usdc_size: Option<String>,
    #[serde(
        rename = "price",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub price: Option<String>,
    #[serde(
        rename = "timestamp",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub timestamp: Option<String>,
    #[serde(rename = "title", default)]
    pub title: Option<String>,
    #[serde(rename = "slug", default)]
    pub slug: Option<String>,
    #[serde(rename = "icon", default)]
    pub icon: Option<String>,
    #[serde(rename = "eventSlug", default)]
    pub event_slug: Option<String>,
    #[serde(rename = "outcome", default)]
    pub outcome: Option<String>,
    #[serde(
        rename = "outcomeIndex",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub outcome_index: Option<String>,
    #[serde(rename = "name", default)]
    pub name: Option<String>,
    #[serde(rename = "pseudonym", default)]
    pub pseudonym: Option<String>,
    #[serde(rename = "bio", default)]
    pub bio: Option<String>,
    #[serde(rename = "profileImage", default)]
    pub profile_image: Option<String>,
    #[serde(rename = "profileImageOptimized", default)]
    pub profile_image_optimized: Option<String>,
    #[serde(rename = "transactionHash", default)]
    pub transaction_hash: Option<String>,
}

/// Combined market metadata and user trades
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketWithUserTrades {
    pub market: MarketBySlug,
    pub trades: Vec<UserTrade>,
}

/// User position from Data API positions endpoint
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct UserPosition {
    #[serde(rename = "proxyWallet", default)]
    pub proxy_wallet: Option<String>,
    #[serde(
        rename = "asset",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub asset: Option<String>,
    #[serde(rename = "conditionId", default)]
    pub condition_id: Option<String>,
    #[serde(
        rename = "size",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub size: Option<String>,
    #[serde(
        rename = "avgPrice",
        deserialize_with = "deserialize_number_or_string",
        default
    )]
    pub avg_price: Option<String>,
}
