### Liquidation Monitor (Async)

Run an async, non-blocking liquidation monitor for Binance and Bybit USDT pairs with Telegram notifications via Bot API.

#### 1) Setup
- Create environment variables (or a .env file) with:
  - `TELEGRAM_BOT_TOKEN`
  - `TELEGRAM_CHAT_ID`
  - Optional: `LIQUIDATION_THRESHOLD` (default: 10000), `RECONNECT_DELAY` (default: 10)

#### 2) Install
```bash
cd /workspace
pip install -r requirements.txt
```

#### 3) Run
```bash
python monitor_async.py
```

The monitor connects to:
- Binance Futures: `wss://fstream.binance.com/ws/!forceOrder@arr`
- Bybit v5 Linear: `wss://stream.bybit.com/v5/public/linear` (topic `liquidation.ALL`)

Only USDT pairs are processed. Signals above the configured threshold are sent to Telegram if token and chat id are set.

