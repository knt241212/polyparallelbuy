# Glory Polymarket Bot
Rust bot for **BTC 5m Up/Down** Polymarket markets.

## Strategy (Current)
The bot uses this exact logic:

1. Place both **Up** and **Down** BUY limit orders at `0.04` (size = `BUY_SHARES`).
2. Monitor Up/Down prices from WebSocket orderbook data.
3. When Up or Down ask is `<= 0.04`, confirm that side as filled.
4. Cancel the opposite buy order.
5. Place SELL limit order for **50%** of bought size at `0.08`.
6. Only **one fill path** is used per 5-minute market.
7. Cancel **both** buy orders if either condition is met before fill:
   - market remaining time is `<= 30` seconds
   - `abs(BTC realtime - BTC 5m open) > 300`
8. Bot displays PnL in status logs:
   - `realized` (closed in simulation flow)
   - `unrealized` (mark-to-market on current position)
   - `total = realized + unrealized`
9. Bot prints final PnL **3 seconds before** each new BTC 5m market.
10. At market end, bot sends `Final PnL: <value>` to Slack if `SLACK_WEBHOOK_URL` is set.

## Market Scope
- BTC 5m only.
- Default mode: auto-detect current BTC 5m market (`btc-updown-5m-{timestamp}`).
- Optional override: set `MARKET_SLUG` to a specific BTC 5m slug.
- Optional test mode: set `POLYMARKET_TOKEN_IDS` with two token IDs (`up,down`).

## Environment Variables
Use `env.example` as baseline:

- `BUY_SHARES=5`: fixed shares per buy.
- `SIMULATION_MODE=false`: when `true`, forces simulation mode even if key is set.
- `SLACK_WEBHOOK_URL=`: optional Slack incoming webhook for final PnL notifications.
- `POLYMARKET_PRIVATE_KEY`: enables real trading when set.
- `FUNDER_ADDRESS`, `SIGNATURE_TYPE`: signing/funding config.
- `MARKET_SLUG` (optional): custom BTC 5m market slug.
- `POLYMARKET_TOKEN_IDS` (optional): manual token IDs for testing.

If `SIMULATION_MODE=true`, bot always runs in simulation mode.
If `SIMULATION_MODE=false` and `POLYMARKET_PRIVATE_KEY` is empty, bot runs in simulation/monitor mode.

## Run
```bash
cargo run --bin price-trigger-bot
```
