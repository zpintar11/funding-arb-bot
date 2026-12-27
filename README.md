# Delta-Neutral Funding Rate Arbitrage Bot & 6-Exchange Scanner

A lightweight, **zero-dependency** Python tool that scans live perpetual futures funding rates across **Hyperliquid, Binance, Bybit, Gate, Bitget, and MEXC**, evaluates bidirectional delta-neutral arbitrage strategies, and simulates a paper-trading (`DRY`) portfolio with realistic fees and risk controls.

## Features

- **Zero external dependencies** — uses only the Python 3.9+ standard library (`urllib`, `http.server`, `threading`, `json`).
- **Zero API keys required** — relies exclusively on free public market data endpoints.
- **Bidirectional Delta-Neutral Strategies** (0% directional market exposure):
  1. `SHORT_PERP` — Long Spot + Short Hyperliquid Perp (`+HL_APY`)
  2. `XEXCH_LONG_HL` — Long Hyperliquid Perp + Short Binance Perp (`BIN_APY - HL_APY`)
  3. `XEXCH_SHORT_HL` — Short Hyperliquid Perp + Long Binance Perp (`HL_APY - BIN_APY`)
  4. `REVERSE_SPOT` — Short Spot (with realistic 8% borrow cost) + Long Hyperliquid Perp
- **6-Exchange Cross-Exchange Scanner** — compares normalized 8h funding spreads across Hyperliquid, Binance, Bybit, Gate, Bitget, and MEXC with median-price outlier filtering.
- **Realistic Paper-Trading Simulator (`DRY`)** — accounts for round-trip fees (`0.14%` single-venue / `0.22%` cross-exchange), entry persistence streaks, minimum hold times, negative-funding stop-outs, and loss cooldowns.
- **Built-in Local Web Dashboard & CLI** — view live opportunities in your browser or terminal.

## Quick Start

Requires **Python 3.9+**. No `pip install` needed.

### 1. Run with the built-in Web UI (default)
```bash
python funding_arb_bot.py --web --port 8085
```
Then open `http://127.0.0.1:8085` in your browser.

### 2. Run a single live scan in the terminal
```bash
python funding_arb_bot.py --once
```

### 3. Output raw JSON (for scripting / piping)
```bash
python funding_arb_bot.py --json
```

## Configuration

Key strategy parameters are defined at the top of `funding_arb_bot.py`:

| Parameter | Default | Description |
|---|---|---|
| `START_USD` | `1000.0` | Virtual starting balance |
| `SLOT_USD` | `100.0` | Position size per slot |
| `MAX_SLOTS` | `9` | Maximum concurrent open positions |
| `MIN_VOL_24H_USD` | `10,000,000` | Minimum 24h volume filter |
| `MIN_OI_USD` | `2,000,000` | Minimum open interest filter |
| `ENTRY_MIN_APY_PCT` | `30.0` | Minimum Net APY for single-venue entry |
| `ENTRY_MIN_APY_XEXCH_PCT` | `45.0` | Minimum Net APY for cross-exchange entry |
| `SCAN_INTERVAL_S` | `300.0` | Background scan interval (5 minutes) |

## Disclaimer

This project runs **strictly in paper-trading (`DRY`) mode** and does not place real orders or hold private keys. It is provided for educational and research purposes only and is not financial advice.

## License

MIT License — see [LICENSE](LICENSE).
