## Liquidation Monitor (Binance & Bybit, USDT pairs)

### Setup

1. Create a virtualenv (optional) and install dependencies:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

2. Configure environment variables. Copy `.env.example` to `.env` and set values, or export them in your shell:

```bash
export TELEGRAM_BOT_TOKEN=your_token
export TELEGRAM_CHAT_ID=your_chat_id
export LIQ_THRESHOLD_USD=10000
```

3. Run the monitor:

```bash
python liquidation_monitor.py
```

### Notes

- The monitor uses asynchronous WebSockets (no blocking calls) and will auto-reconnect on failures.
- Telegram messages use HTML formatting to avoid MarkdownV2 escaping issues.
- Only USDT pairs are considered.
- Threshold is applied on notional value: quantity × price (in USDT).

