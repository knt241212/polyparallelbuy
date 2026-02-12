//! Price Trigger Bot (BTC 5m)
//!
//! Strategy:
//! 1. Place both Up and Down BUY limit orders at 0.04.
//! 2. When Up or Down ask < 0.04, confirm fill for that side.
//! 3. After fill confirmation, place SELL limit order at 0.08 for 100%.

use alloy::primitives::Address;
use alloy::signers::local::LocalSigner;
use alloy::signers::Signer;
use anyhow::{Context, Result};
use chrono::Utc;
use polymarket_client_sdk::auth::state::Authenticated;
use polymarket_client_sdk::auth::Normal;
use polymarket_client_sdk::clob::types::{OrderType, Side, SignatureType};
use polymarket_client_sdk::clob::Client;
use polymarket_client_sdk::{POLYGON, PRIVATE_KEY_VAR};
use polymarket_sdk::{BookMessage, GammaClient, PriceChangeMessage, WebSocketClient, WebSocketMessage};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;
use serde::Serialize;
use std::str::FromStr;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::RwLock;
use tracing::{error, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

const BUY_LIMIT_PRICE: Decimal = dec!(0.04);
const TAKE_PROFIT_LIMIT_PRICE: Decimal = dec!(0.08);
const TAKE_PROFIT_RATIO: Decimal = dec!(1.0);
const BTC_DIFF_LIMIT: Decimal = dec!(100);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    Up,
    Down,
}

#[derive(Debug, Clone)]
struct Position {
    direction: Direction,
    token_id: String,
    amount: Decimal,
    entry_price: Decimal,
    tp_amount: Decimal,
    tp_filled: bool,
    take_profit_order_placed: bool,
}

#[derive(Debug, Clone)]
struct BotState {
    up_token_id: String,
    down_token_id: String,
    market_expiry_ts: u64,
    buy_shares: Decimal,
    btc_open_price: Option<Decimal>,
    btc_realtime_price: Option<Decimal>,
    up_bid: Option<Decimal>,
    up_ask: Option<Decimal>,
    down_bid: Option<Decimal>,
    down_ask: Option<Decimal>,
    buy_done_in_market: bool,
    buy_orders_cancelled: bool,
    initial_buy_orders_placed: bool,
    simulation_mode: bool,
    realized_pnl: Decimal,
    up_buy_order_id: Option<String>,
    down_buy_order_id: Option<String>,
    position: Option<Position>,
    final_pnl_displayed_for_market: bool,
}

impl BotState {
    fn new(
        up_token_id: String,
        down_token_id: String,
        market_expiry_ts: u64,
        buy_shares: Decimal,
        simulation_mode: bool,
    ) -> Self {
        Self {
            up_token_id,
            down_token_id,
            market_expiry_ts,
            buy_shares,
            btc_open_price: None,
            btc_realtime_price: None,
            up_bid: None,
            up_ask: None,
            down_bid: None,
            down_ask: None,
            buy_done_in_market: false,
            buy_orders_cancelled: false,
            initial_buy_orders_placed: false,
            simulation_mode,
            realized_pnl: Decimal::ZERO,
            up_buy_order_id: None,
            down_buy_order_id: None,
            position: None,
            final_pnl_displayed_for_market: false,
        }
    }

    fn is_market_expired(&self) -> bool {
        if self.market_expiry_ts == u64::MAX {
            return false;
        }
        let now = Utc::now().timestamp() as u64;
        now >= self.market_expiry_ts
    }

    fn update_market(&mut self, up_token_id: String, down_token_id: String, market_expiry_ts: u64) {
        self.up_token_id = up_token_id;
        self.down_token_id = down_token_id;
        self.market_expiry_ts = market_expiry_ts;
        self.btc_open_price = None;
        self.btc_realtime_price = None;
        self.up_bid = None;
        self.up_ask = None;
        self.down_bid = None;
        self.down_ask = None;
        self.buy_done_in_market = false;
        self.buy_orders_cancelled = false;
        self.initial_buy_orders_placed = false;
        self.realized_pnl = Decimal::ZERO;
        self.up_buy_order_id = None;
        self.down_buy_order_id = None;
        self.position = None;
        self.final_pnl_displayed_for_market = false;
    }
}

#[derive(Clone)]
struct TradingClient {
    client: Client<Authenticated<Normal>>,
    private_key: String,
}

#[derive(Clone)]
struct BtcPriceMonitor {
    http: reqwest::Client,
}

impl BtcPriceMonitor {
    fn new() -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(8))
            .build()
            .context("failed to build BTC price HTTP client")?;
        Ok(Self { http })
    }

    async fn fetch_open_and_realtime(&self) -> Result<(Decimal, Decimal)> {
        let open_price = self.fetch_open_price_5m().await?;
        let realtime_price = self.fetch_realtime_price().await?;
        Ok((open_price, realtime_price))
    }

    async fn fetch_open_price_5m(&self) -> Result<Decimal> {
        let url = "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=1";
        let rows: Vec<Vec<serde_json::Value>> = self
            .http
            .get(url)
            .send()
            .await
            .context("failed requesting BTC 5m open price")?
            .json()
            .await
            .context("failed parsing BTC 5m open price response")?;

        let open_str = rows
            .first()
            .and_then(|row| row.get(1))
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow::anyhow!("missing BTC 5m open price in response"))?;

        Decimal::from_str(open_str).context("invalid BTC 5m open price value")
    }

    async fn fetch_realtime_price(&self) -> Result<Decimal> {
        #[derive(Deserialize)]
        struct TickerResponse {
            price: String,
        }

        let url = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT";
        let payload: TickerResponse = self
            .http
            .get(url)
            .send()
            .await
            .context("failed requesting BTC realtime price")?
            .json()
            .await
            .context("failed parsing BTC realtime price response")?;

        Decimal::from_str(&payload.price).context("invalid BTC realtime price value")
    }
}

#[derive(Debug)]
enum FillSide {
    Up,
    Down,
}

#[derive(Serialize)]
struct SlackMessage {
    text: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "scripts=info,polymarket_sdk=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    dotenv::dotenv().ok();

    let buy_shares = std::env::var("BUY_SHARES")
        .unwrap_or_else(|_| "5".to_string())
        .trim()
        .parse::<Decimal>()
        .context("BUY_SHARES must be a decimal number")?;

    if buy_shares <= dec!(0) {
        anyhow::bail!("BUY_SHARES must be > 0");
    }

    let simulation_mode = parse_bool_env("SIMULATION_MODE", false);

    let trading_client = if simulation_mode {
        None
    } else {
        if let Ok(pk) = std::env::var(PRIVATE_KEY_VAR) {
            if pk.trim().is_empty() {
                None
            } else {
                Some(initialize_trading_client(&pk).await?)
            }
        } else {
            None
        }
    };

    if simulation_mode {
        warn!("SIMULATION_MODE enabled. Running in simulation mode.");
    } else if trading_client.is_none() {
        warn!("POLYMARKET_PRIVATE_KEY not set. Running in monitor/sim mode.");
    }

    let slack_webhook_url = std::env::var("SLACK_WEBHOOK_URL")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());

    let (up_token_id, down_token_id, market_expiry_ts) = get_token_ids_for_btc_market().await?;
    let state = Arc::new(RwLock::new(BotState::new(
        up_token_id.clone(),
        down_token_id.clone(),
        market_expiry_ts,
        buy_shares,
        simulation_mode,
    )));
    let price_monitor = BtcPriceMonitor::new()?;
    if let Err(e) = refresh_btc_prices(&state, &price_monitor).await {
        warn!("Initial BTC price fetch failed: {}", e);
    }

    let mut receiver = connect_websocket_with_retry(vec![up_token_id, down_token_id]).await?;
    place_initial_buy_orders(&state, &trading_client).await?;

    println!("========================================");
    println!("      BTC 5m PRICE TRIGGER BOT");
    println!("========================================");
    println!("Buy shares per entry (BUY_SHARES): {}", buy_shares);
    println!("Market-start buy orders: UP and DOWN limit @ {}", BUY_LIMIT_PRICE);
    println!("Fill confirmation trigger: ask < {}", BUY_LIMIT_PRICE);
    println!("Re-entry: disabled (no new buy orders in same market)");
    println!("Take profit order: 100% limit sell @ {}", TAKE_PROFIT_LIMIT_PRICE);
    println!("Buy-cancel condition: only if |BTC diff| > {}", BTC_DIFF_LIMIT);
    println!("Internal price checks: on every incoming WebSocket price update");
    println!("Status logs: every 1 second");
    println!("Simulation mode: {}", simulation_mode);
    println!("Trading: {}", if trading_client.is_some() { "ENABLED" } else { "SIMULATION" });
    println!("========================================\n");

    let state_for_btc_task = state.clone();
    let price_monitor_for_btc_task = price_monitor.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(3));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if let Err(e) = refresh_btc_prices(&state_for_btc_task, &price_monitor_for_btc_task).await {
                warn!("BTC price refresh failed: {}", e);
            }
        }
    });

    let mut status_interval = tokio::time::interval(tokio::time::Duration::from_secs(1));
    status_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            _ = signal::ctrl_c() => {
                println!("\n[SHUTDOWN] Stopping bot...");
                break;
            }
            msg = receiver.recv() => {
                match msg {
                    Some(message) => {
                        let should_evaluate = match message {
                            WebSocketMessage::Book(book) => {
                                update_from_book_message(&state, &book).await;
                                true
                            }
                            WebSocketMessage::PriceChange(price_change) => {
                                update_from_price_change_message(&state, &price_change).await;
                                true
                            }
                            _ => false
                        };

                        if should_evaluate {
                            if let Err(e) = evaluate_strategy(&state, &trading_client).await {
                                error!("Strategy evaluation error: {}", e);
                            }
                        }
                    }
                    None => {
                        warn!("WebSocket channel closed. Reconnecting...");
                        let (up_token, down_token) = {
                            let s = state.read().await;
                            (s.up_token_id.clone(), s.down_token_id.clone())
                        };
                        receiver = connect_websocket_with_retry(vec![up_token, down_token]).await?;
                    }
                }
            }
            _ = status_interval.tick() => {
                if let Err(e) = cancel_initial_buy_orders_if_blocked(&state, &trading_client).await {
                    warn!("Failed cancelling blocked buy orders: {}", e);
                }
                if let Err(e) = print_status(&state).await {
                    warn!("Status print failed: {}", e);
                }

                let (expired, should_display_final_pnl) = {
                    let s = state.read().await;
                    let now = Utc::now().timestamp() as u64;
                    let remaining = remaining_seconds(s.market_expiry_ts, now);
                    let should_display = !s.final_pnl_displayed_for_market
                        && remaining.is_some_and(|r| r <= 3);
                    (s.is_market_expired(), should_display)
                };

                if should_display_final_pnl {
                    let final_pnl = calculate_total_pnl(&state).await;
                    println!(
                        "[MARKET] Final PnL 3s before new BTC 5m market: {}",
                        final_pnl.round_dp(6)
                    );
                    let mut s = state.write().await;
                    s.final_pnl_displayed_for_market = true;
                }

                if expired {
                    let final_pnl = calculate_total_pnl(&state).await;
                    if let Some(url) = slack_webhook_url.as_deref() {
                        if let Err(e) = send_final_pnl_to_slack(url, final_pnl).await {
                            warn!("Failed to send Final PnL to Slack: {}", e);
                        }
                    } else {
                        warn!("SLACK_WEBHOOK_URL not set. Final PnL was not sent.");
                    }
                    println!("\n[MARKET] Current BTC 5m market expired. Rotating to next market...");
                    let (new_up, new_down, new_expiry) = get_token_ids_with_retry().await?;

                    {
                        let mut s = state.write().await;
                        s.update_market(new_up.clone(), new_down.clone(), new_expiry);
                    }

                    receiver = connect_websocket_with_retry(vec![new_up, new_down]).await?;
                    if let Err(e) = refresh_btc_prices(&state, &price_monitor).await {
                        warn!("BTC price refresh after market rotation failed: {}", e);
                    }
                    place_initial_buy_orders(&state, &trading_client).await?;

                    println!("[MARKET] Rotation complete. Monitoring new market.\n");
                }
            }
        }
    }

    println!("[SHUTDOWN] Complete");
    Ok(())
}

async fn refresh_btc_prices(state: &Arc<RwLock<BotState>>, price_monitor: &BtcPriceMonitor) -> Result<()> {
    let (open, realtime) = price_monitor.fetch_open_and_realtime().await?;
    let mut s = state.write().await;
    s.btc_open_price = Some(open);
    s.btc_realtime_price = Some(realtime);
    Ok(())
}

async fn update_from_book_message(state: &Arc<RwLock<BotState>>, book: &BookMessage) {
    let best_bid = book.bids.iter().map(|entry| entry.price).max();
    let best_ask = book.asks.iter().map(|entry| entry.price).min();

    let mut s = state.write().await;
    if book.asset_id == s.up_token_id {
        s.up_bid = best_bid;
        s.up_ask = best_ask;
    } else if book.asset_id == s.down_token_id {
        s.down_bid = best_bid;
        s.down_ask = best_ask;
    }
}

async fn update_from_price_change_message(state: &Arc<RwLock<BotState>>, message: &PriceChangeMessage) {
    let mut s = state.write().await;
    for change in &message.price_changes {
        let best_bid = Decimal::from_str(&change.best_bid).ok();
        let best_ask = Decimal::from_str(&change.best_ask).ok();

        if change.asset_id == s.up_token_id {
            if let Some(v) = best_bid {
                s.up_bid = Some(v);
            }
            if let Some(v) = best_ask {
                s.up_ask = Some(v);
            }
        } else if change.asset_id == s.down_token_id {
            if let Some(v) = best_bid {
                s.down_bid = Some(v);
            }
            if let Some(v) = best_ask {
                s.down_ask = Some(v);
            }
        }
    }
}

async fn print_status(state: &Arc<RwLock<BotState>>) -> Result<()> {
    let snapshot = {
        let s = state.read().await;
        (
            s.market_expiry_ts,
            s.btc_open_price,
            s.btc_realtime_price,
            s.up_bid,
            s.up_ask,
            s.down_bid,
            s.down_ask,
            s.buy_done_in_market,
            s.buy_orders_cancelled,
            s.initial_buy_orders_placed,
            s.simulation_mode,
            s.realized_pnl,
            s.up_buy_order_id.clone(),
            s.down_buy_order_id.clone(),
            s.position.clone(),
        )
    };

    let now = Utc::now().timestamp() as u64;
    let remaining = remaining_seconds(snapshot.0, now);
    let btc_diff = match (snapshot.1, snapshot.2) {
        (Some(open), Some(rt)) => Some((rt - open).abs()),
        _ => None,
    };
    println!("[STATUS] Up bid/ask: {:?} / {:?}", snapshot.3, snapshot.4);
    println!("[STATUS] Down bid/ask: {:?} / {:?}", snapshot.5, snapshot.6);
    println!(
        "[STATUS] BTC open/realtime/diff: {:?} / {:?} / {:?}",
        snapshot.1, snapshot.2, btc_diff
    );
    println!("[STATUS] Time remaining: {:?}s", remaining);
    let unrealized_pnl = if let Some(position) = snapshot.14.as_ref() {
        let current_bid = match position.direction {
            Direction::Up => snapshot.3,
            Direction::Down => snapshot.5,
        };
        current_bid
            .map(|bid| (bid - position.entry_price) * position.amount)
            .unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };
    let total_pnl = snapshot.11 + unrealized_pnl;

    if let Some(position) = snapshot.14 {
        println!(
            "[STATUS] Position: {:?}, token={}, amount={}, entry={}, tp_amount={}, TP_order_placed={}, TP_filled={}",
            position.direction,
            position.token_id,
            position.amount,
            position.entry_price,
            position.tp_amount,
            position.take_profit_order_placed,
            position.tp_filled
        );
    } else {
        println!("[STATUS] Position: none");
    }
    println!("[STATUS] Initial buy orders placed: {}", snapshot.9);
    println!("[STATUS] Buy already used this market: {}", snapshot.7);
    println!("[STATUS] Buy orders cancelled by guard: {}", snapshot.8);
    println!("[STATUS] Simulation mode: {}", snapshot.10);
    println!("[STATUS] Up buy order id: {:?}", snapshot.12);
    println!("[STATUS] Down buy order id: {:?}", snapshot.13);
    println!(
        "[STATUS] PnL => realized: {}, unrealized: {}, total: {}",
        snapshot.11, unrealized_pnl, total_pnl
    );

    println!("");
    Ok(())
}

async fn calculate_total_pnl(state: &Arc<RwLock<BotState>>) -> Decimal {
    let s = state.read().await;

    let unrealized = if let Some(position) = s.position.as_ref() {
        let current_bid = match position.direction {
            Direction::Up => s.up_bid,
            Direction::Down => s.down_bid,
        };
        current_bid
            .map(|bid| (bid - position.entry_price) * position.amount)
            .unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    };

    s.realized_pnl + unrealized
}

async fn send_final_pnl_to_slack(webhook_url: &str, final_pnl: Decimal) -> Result<()> {
    let payload = SlackMessage {
        text: format!("Final PnL: {}", final_pnl.round_dp(6)),
    };

    let client = reqwest::Client::new();
    let response = client.post(webhook_url).json(&payload).send().await?;
    if !response.status().is_success() {
        anyhow::bail!("Slack webhook returned status {}", response.status());
    }
    Ok(())
}

async fn evaluate_strategy(
    state: &Arc<RwLock<BotState>>,
    trading_client: &Option<TradingClient>,
) -> Result<()> {
    cancel_initial_buy_orders_if_blocked(state, trading_client).await?;
    maybe_fill_take_profit_in_simulation(state).await;

    let snapshot = {
        let s = state.read().await;
        (
            s.up_token_id.clone(),
            s.down_token_id.clone(),
            s.buy_shares,
            s.up_ask,
            s.down_ask,
            s.buy_done_in_market,
            s.initial_buy_orders_placed,
            s.position.clone(),
        )
    };

    if !snapshot.6 || snapshot.5 || snapshot.7.is_some() {
        return Ok(());
    }

    let up_hit = snapshot.3.is_some_and(|p| p < BUY_LIMIT_PRICE);
    let down_hit = snapshot.4.is_some_and(|p| p < BUY_LIMIT_PRICE);

    let fill_side = if up_hit && down_hit {
        if snapshot.3.unwrap_or(dec!(1)) <= snapshot.4.unwrap_or(dec!(1)) {
            Some(FillSide::Up)
        } else {
            Some(FillSide::Down)
        }
    } else if up_hit {
        Some(FillSide::Up)
    } else if down_hit {
        Some(FillSide::Down)
    } else {
        None
    };

    if let Some(side) = fill_side {
        confirm_fill_and_place_tp(state, trading_client, side).await?;
    }

    Ok(())
}

fn remaining_seconds(market_expiry_ts: u64, now_ts: u64) -> Option<u64> {
    if market_expiry_ts == u64::MAX {
        None
    } else {
        Some(market_expiry_ts.saturating_sub(now_ts))
    }
}

fn parse_bool_env(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

async fn cancel_initial_buy_orders_if_blocked(
    state: &Arc<RwLock<BotState>>,
    trading_client: &Option<TradingClient>,
) -> Result<()> {
    let snapshot = {
        let s = state.read().await;
        (
            s.btc_open_price,
            s.btc_realtime_price,
            s.initial_buy_orders_placed,
            s.buy_done_in_market,
            s.buy_orders_cancelled,
            s.position.is_some(),
            s.up_buy_order_id.clone(),
            s.down_buy_order_id.clone(),
        )
    };

    if !snapshot.2 || snapshot.3 || snapshot.4 || snapshot.5 {
        return Ok(());
    }

    let btc_diff = match (snapshot.0, snapshot.1) {
        (Some(open), Some(rt)) => Some((rt - open).abs()),
        _ => None,
    };
    let diff_blocked = btc_diff.is_some_and(|d| d > BTC_DIFF_LIMIT);

    if !diff_blocked {
        return Ok(());
    }

    println!(
        "[RISK] Cancelling both buy orders (btc_diff={:?}, limit={})",
        btc_diff, BTC_DIFF_LIMIT
    );

    if let Some(client) = trading_client {
        if let Some(order_id) = snapshot.6.as_ref() {
            match cancel_order(client, order_id).await {
                Ok(true) => println!("[RISK] Cancelled UP buy order: {}", order_id),
                Ok(false) => println!("[RISK] UP buy order not cancelled: {}", order_id),
                Err(e) => println!("[RISK] Failed to cancel UP buy order {}: {}", order_id, e),
            }
        }
        if let Some(order_id) = snapshot.7.as_ref() {
            match cancel_order(client, order_id).await {
                Ok(true) => println!("[RISK] Cancelled DOWN buy order: {}", order_id),
                Ok(false) => println!("[RISK] DOWN buy order not cancelled: {}", order_id),
                Err(e) => println!("[RISK] Failed to cancel DOWN buy order {}: {}", order_id, e),
            }
        }
    } else {
        println!("[RISK][SIM] Would cancel both buy orders now");
    }

    let mut s = state.write().await;
    s.up_buy_order_id = None;
    s.down_buy_order_id = None;
    s.initial_buy_orders_placed = false;
    s.buy_orders_cancelled = true;
    s.buy_done_in_market = true;
    Ok(())
}

async fn maybe_fill_take_profit_in_simulation(state: &Arc<RwLock<BotState>>) {
    let mut s = state.write().await;
    if !s.simulation_mode {
        return;
    }
    let up_bid = s.up_bid;
    let down_bid = s.down_bid;

    let mut realized_delta = Decimal::ZERO;
    let mut log_line: Option<(Direction, Decimal, Decimal)> = None;

    if let Some(pos) = s.position.as_mut() {
        if pos.take_profit_order_placed && !pos.tp_filled {
            let current_bid = match pos.direction {
                Direction::Up => up_bid,
                Direction::Down => down_bid,
            };
            if current_bid.is_some_and(|p| p >= TAKE_PROFIT_LIMIT_PRICE) {
                let sold = pos.tp_amount.min(pos.amount);
                if sold > Decimal::ZERO {
                    realized_delta = (TAKE_PROFIT_LIMIT_PRICE - pos.entry_price) * sold;
                    pos.amount = (pos.amount - sold).max(Decimal::ZERO);
                    pos.tp_filled = true;
                    log_line = Some((pos.direction, sold, realized_delta));
                }
            }
        }
    }

    if realized_delta != Decimal::ZERO {
        s.realized_pnl += realized_delta;
    }
    if let Some((direction, sold, pnl_delta)) = log_line {
        println!(
            "[SIM] TP filled for {:?}: sold={} @ {}, realized_pnl_delta={}",
            direction, sold, TAKE_PROFIT_LIMIT_PRICE, pnl_delta
        );
    }
}

async fn place_initial_buy_orders(
    state: &Arc<RwLock<BotState>>,
    trading_client: &Option<TradingClient>,
) -> Result<()> {
    let snapshot = {
        let s = state.read().await;
        (
            s.up_token_id.clone(),
            s.down_token_id.clone(),
            s.buy_shares,
            s.initial_buy_orders_placed,
            s.buy_done_in_market,
            s.buy_orders_cancelled,
        )
    };

    if snapshot.3 || snapshot.4 || snapshot.5 {
        return Ok(());
    }

    println!(
        "[ENTRY] Market start: placing one-time BUY limit orders: UP @ {}, DOWN @ {}, size={}",
        BUY_LIMIT_PRICE, BUY_LIMIT_PRICE, snapshot.2
    );

    let (up_order_id, down_order_id) = if let Some(client) = trading_client {
        let up_id = execute_order(client, &snapshot.0, snapshot.2, BUY_LIMIT_PRICE, Side::Buy).await?;
        let down_id = execute_order(client, &snapshot.1, snapshot.2, BUY_LIMIT_PRICE, Side::Buy).await?;
        println!("[ENTRY] UP buy order placed: {}", up_id);
        println!("[ENTRY] DOWN buy order placed: {}", down_id);
        (Some(up_id), Some(down_id))
    } else {
        println!(
            "[ENTRY][SIM] Would place UP/DOWN buy limit orders @ {} size={}",
            BUY_LIMIT_PRICE, snapshot.2
        );
        (Some("sim-up-order".to_string()), Some("sim-down-order".to_string()))
    };

    let mut s = state.write().await;
    s.up_buy_order_id = up_order_id;
    s.down_buy_order_id = down_order_id;
    s.initial_buy_orders_placed = true;
    s.buy_orders_cancelled = false;
    Ok(())
}

async fn confirm_fill_and_place_tp(
    state: &Arc<RwLock<BotState>>,
    trading_client: &Option<TradingClient>,
    fill_side: FillSide,
) -> Result<()> {
    let (direction, token_id, amount, opposite_order_id) = {
        let mut s = state.write().await;
        if s.buy_done_in_market || s.position.is_some() {
            return Ok(());
        }

        let (direction, token_id, opposite_order_id) = match fill_side {
            FillSide::Up => (
                Direction::Up,
                s.up_token_id.clone(),
                s.down_buy_order_id.clone(),
            ),
            FillSide::Down => (
                Direction::Down,
                s.down_token_id.clone(),
                s.up_buy_order_id.clone(),
            ),
        };

        s.buy_done_in_market = true;
        s.initial_buy_orders_placed = false;
        s.up_buy_order_id = None;
        s.down_buy_order_id = None;
        s.position = Some(Position {
            direction,
            token_id: token_id.clone(),
            amount: s.buy_shares,
            entry_price: BUY_LIMIT_PRICE,
            tp_amount: (s.buy_shares * TAKE_PROFIT_RATIO).round_dp(6),
            tp_filled: false,
            take_profit_order_placed: false,
        });

        (direction, token_id, s.buy_shares, opposite_order_id)
    };

    println!(
        "[FILL] {:?} ask < {}. Confirmed fill for token {}",
        direction, BUY_LIMIT_PRICE, token_id
    );

    if let Some(client) = trading_client {
        if let Some(order_id) = opposite_order_id {
            match cancel_order(client, &order_id).await {
                Ok(true) => println!("[FILL] Cancelled opposite buy order: {}", order_id),
                Ok(false) => println!("[FILL] Opposite buy order not cancelled: {}", order_id),
                Err(e) => println!("[FILL] Failed to cancel opposite order {}: {}", order_id, e),
            }
        }

        let tp_amount = (amount * TAKE_PROFIT_RATIO).round_dp(6);
        let tp_order_id =
            execute_order(client, &token_id, tp_amount, TAKE_PROFIT_LIMIT_PRICE, Side::Sell).await?;
        println!(
            "[TP] Placed 100% take-profit order: token={}, amount={}, price={}, order_id={}",
            token_id, tp_amount, TAKE_PROFIT_LIMIT_PRICE, tp_order_id
        );
    } else {
        let tp_amount = (amount * TAKE_PROFIT_RATIO).round_dp(6);
        println!(
            "[TP][SIM] Would place 100% take-profit sell order: token={}, amount={}, price={}",
            token_id, tp_amount, TAKE_PROFIT_LIMIT_PRICE
        );
    }

    let mut s = state.write().await;
    if let Some(pos) = s.position.as_mut() {
        pos.take_profit_order_placed = true;
    }
    Ok(())
}

async fn initialize_trading_client(private_key: &str) -> Result<TradingClient> {
    let signer = LocalSigner::from_str(private_key)?.with_chain_id(Some(POLYGON));
    let signer_address = signer.address();

    let signature_type = match std::env::var("SIGNATURE_TYPE")
        .unwrap_or_else(|_| "1".to_string())
        .parse::<u8>()
        .unwrap_or(1)
    {
        0 => SignatureType::Eoa,
        1 => SignatureType::Proxy,
        2 => SignatureType::GnosisSafe,
        _ => SignatureType::Proxy,
    };

    let funder_address = std::env::var("FUNDER_ADDRESS")
        .ok()
        .and_then(|addr| if addr.is_empty() { None } else { addr.parse::<Address>().ok() })
        .unwrap_or(signer_address);

    println!("[AUTH] Signer: {}", signer_address);
    println!("[AUTH] Funder: {}", funder_address);
    println!("[AUTH] Signature Type: {:?}\n", signature_type);

    let config = polymarket_client_sdk::clob::Config::builder()
        .use_server_time(true)
        .build();
    let client = Client::new("https://clob.polymarket.com", config)?
        .authentication_builder(&signer)
        .funder(funder_address)
        .signature_type(signature_type)
        .authenticate()
        .await?;

    Ok(TradingClient {
        client,
        private_key: private_key.to_string(),
    })
}

async fn execute_order(
    trading_client: &TradingClient,
    token_id: &str,
    amount: Decimal,
    price: Decimal,
    side: Side,
) -> Result<String> {
    let order = trading_client
        .client
        .limit_order()
        .token_id(token_id)
        .size(amount)
        .price(price.round_dp(6).max(dec!(0.000001)))
        .side(side)
        .order_type(OrderType::GTC)
        .build()
        .await?;

    let signer = LocalSigner::from_str(&trading_client.private_key)?.with_chain_id(Some(POLYGON));
    let signed_order = trading_client.client.sign(&signer, order).await?;
    let responses = trading_client.client.post_order(signed_order).await?;

    let response = responses
        .first()
        .ok_or_else(|| anyhow::anyhow!("no response from order submission"))?;

    if response.success && !response.order_id.is_empty() {
        Ok(response.order_id.clone())
    } else {
        Err(anyhow::anyhow!(
            "order failed: {}",
            response.error_msg.as_deref().unwrap_or("unknown")
        ))
    }
}

async fn cancel_order(trading_client: &TradingClient, order_id: &str) -> Result<bool> {
    match trading_client.client.cancel_order(order_id).await {
        Ok(response) => {
            if response.canceled.contains(&order_id.to_string()) {
                Ok(true)
            } else {
                Ok(false)
            }
        }
        Err(e) => Err(e.into()),
    }
}

async fn connect_websocket_with_retry(
    token_ids: Vec<String>,
) -> Result<tokio::sync::mpsc::Receiver<WebSocketMessage>> {
    let mut retry = 0u32;
    loop {
        match WebSocketClient::new().connect(token_ids.clone()).await {
            Ok(rx) => {
                if retry > 0 {
                    println!("[WS] Reconnected after {} retry attempts", retry);
                } else {
                    println!("[WS] Connected");
                }
                return Ok(rx);
            }
            Err(e) => {
                retry += 1;
                let delay = std::cmp::min(1u64 << (retry.saturating_sub(1)), 15u64);
                warn!("WebSocket connect failed (attempt {}): {}. Retrying in {}s", retry, e, delay);
                tokio::time::sleep(tokio::time::Duration::from_secs(delay)).await;
            }
        }
    }
}

async fn get_token_ids_with_retry() -> Result<(String, String, u64)> {
    let mut retry = 0u32;
    loop {
        match get_token_ids_for_btc_market().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                retry += 1;
                let delay = std::cmp::min(2u64 << (retry.saturating_sub(1)), 10u64);
                warn!("Failed fetching BTC market token IDs (attempt {}): {}. Retrying in {}s", retry, e, delay);
                tokio::time::sleep(tokio::time::Duration::from_secs(delay)).await;
            }
        }
    }
}

async fn get_token_ids_for_btc_market() -> Result<(String, String, u64)> {
    if let Ok(token_ids_str) = std::env::var("POLYMARKET_TOKEN_IDS") {
        let token_ids: Vec<String> = token_ids_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        if token_ids.len() == 2 {
            println!("[CONFIG] Using POLYMARKET_TOKEN_IDS from env (manual mode)");
            return Ok((token_ids[0].clone(), token_ids[1].clone(), u64::MAX));
        }

        if !token_ids.is_empty() {
            anyhow::bail!(
                "POLYMARKET_TOKEN_IDS must contain exactly 2 token IDs (up,down), got {}",
                token_ids.len()
            );
        }
    }

    if let Ok(custom_slug) = std::env::var("MARKET_SLUG") {
        let slug = custom_slug.trim();
        if !slug.is_empty() {
            if !slug.starts_with("btc-updown-5m-") {
                anyhow::bail!(
                    "MARKET_SLUG must be a BTC 5m up/down slug like btc-updown-5m-{{timestamp}}, got {}",
                    slug
                );
            }
            println!("[CONFIG] Using custom MARKET_SLUG: {}", slug);
            let expiry = extract_expiry_from_slug(slug).unwrap_or(u64::MAX);
            return get_token_ids_from_slug(slug, expiry).await;
        }
    }

    let (slug, expiry) = generate_current_btc_market_slug();
    println!("[CONFIG] Auto-detected BTC market slug: {}", slug);
    get_token_ids_from_slug(&slug, expiry).await
}

async fn get_token_ids_from_slug(slug: &str, market_expiry_ts: u64) -> Result<(String, String, u64)> {
    let gamma_client = GammaClient::new();
    let market = gamma_client
        .get_market_by_slug(slug, None)
        .await
        .with_context(|| format!("failed to fetch market by slug: {}", slug))?;

    let outcomes_str = market
        .outcomes
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("market has no outcomes: {}", slug))?;

    let outcomes: Vec<String> = serde_json::from_str(outcomes_str)
        .with_context(|| format!("failed to parse outcomes: {}", outcomes_str))?;

    let has_up = outcomes.iter().any(|o| o.eq_ignore_ascii_case("up"));
    let has_down = outcomes.iter().any(|o| o.eq_ignore_ascii_case("down"));

    if !has_up || !has_down {
        anyhow::bail!("market is not Up/Down: {} (outcomes={:?})", slug, outcomes);
    }

    let clob_token_ids = market
        .clob_token_ids
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("market has no clob_token_ids: {}", slug))?;

    let token_ids: Vec<String> = serde_json::from_str(clob_token_ids)
        .with_context(|| format!("failed to parse clob_token_ids: {}", clob_token_ids))?;

    if token_ids.len() != 2 {
        anyhow::bail!("expected 2 token IDs, got {}: {:?}", token_ids.len(), token_ids);
    }

    let up_idx = outcomes
        .iter()
        .position(|o| o.eq_ignore_ascii_case("up"))
        .ok_or_else(|| anyhow::anyhow!("missing Up outcome"))?;
    let down_idx = outcomes
        .iter()
        .position(|o| o.eq_ignore_ascii_case("down"))
        .ok_or_else(|| anyhow::anyhow!("missing Down outcome"))?;

    let up_token_id = token_ids[up_idx].clone();
    let down_token_id = token_ids[down_idx].clone();

    println!(
        "[CONFIG] Market: {}",
        market.question.as_deref().unwrap_or(slug)
    );

    Ok((up_token_id, down_token_id, market_expiry_ts))
}

fn extract_expiry_from_slug(slug: &str) -> Option<u64> {
    // btc-updown-5m-{timestamp}; add 300 seconds for 5m expiry.
    let ts = slug.split('-').last()?.parse::<u64>().ok()?;
    Some(ts + 300)
}

fn generate_current_btc_market_slug() -> (String, u64) {
    let now = Utc::now().timestamp() as u64;
    let interval = 300u64;
    let current_boundary = (now / interval) * interval;
    let next_boundary = current_boundary + interval;
    let slug = format!("btc-updown-5m-{}", current_boundary);

    println!(
        "[CONFIG] current_ts={}, market_start={}, market_expiry={}",
        now, current_boundary, next_boundary
    );

    (slug, next_boundary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_remaining_seconds_boundary() {
        let now = 1_700_000_000u64;
        let expiry = now + 42;
        assert_eq!(remaining_seconds(expiry, now), Some(42));
        assert_eq!(remaining_seconds(now - 1, now), Some(0));
        assert_eq!(remaining_seconds(u64::MAX, now), None);
    }
}
