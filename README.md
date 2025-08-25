# Liquidation Monitor

A real-time cryptocurrency liquidation monitoring system that tracks large liquidations on Binance and Bybit exchanges and sends alerts via Telegram.

## Features

- **Real-time Monitoring**: WebSocket connections to Binance and Bybit for instant liquidation alerts
- **USDT Pairs Only**: Focused monitoring on USDT trading pairs
- **Configurable Threshold**: Set minimum liquidation value to monitor
- **Telegram Notifications**: Instant alerts sent to your Telegram chat
- **Auto-reconnection**: Automatic WebSocket reconnection on connection loss
- **Modular Design**: Clean, organized code structure for easy maintenance

## Project Structure

```
liquidation-monitor/
├── config.py              # Configuration settings
├── logger_config.py       # Logging configuration
├── telegram_handler.py    # Telegram bot functionality
├── websocket_handlers.py  # Exchange WebSocket handlers
├── liquidation_monitor.py # Main monitor class
├── main.py                # Main application entry point
├── quick_start.py         # Quick start script (like your original)
├── requirements.txt       # Dependencies
└── README.md             # This file
```

## Installation

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Set up environment variables (optional):
```bash
export TELEGRAM_BOT_TOKEN="your_bot_token"
export TELEGRAM_CHAT_ID="your_chat_id"
```

## Usage

### Quick Start (Original Script Equivalent)

```python
# Run the quick start script
python quick_start.py
```

Or in Jupyter notebook:
```python
from quick_start import quick_start
monitor_app = await quick_start()
```

### Manual Setup

```python
from main import app
import asyncio

# Setup with your credentials
await app.setup(
    bot_token="your_telegram_bot_token",
    chat_id="your_chat_id", 
    threshold=10000  # $10,000 minimum
)

# Start monitoring
app.start()

# Check status
app.status()

# Stop monitoring
app.stop()
```

### Configuration

Edit `config.py` to modify default settings:

- `DEFAULT_LIQUIDATION_THRESHOLD`: Minimum liquidation value to alert
- `RECONNECT_DELAY`: Seconds to wait before reconnecting
- `SUPPORTED_QUOTE_CURRENCIES`: Quote currencies to monitor (default: USDT)

## Telegram Setup

1. Create a Telegram bot:
   - Message @BotFather on Telegram
   - Use `/newbot` command
   - Get your bot token

2. Get your chat ID:
   - Message your bot
   - Visit: `https://api.telegram.org/bot<TOKEN>/getUpdates`
   - Find your chat ID in the response

## Monitoring Details

### Exchanges
- **Binance**: Futures liquidations via WebSocket
- **Bybit**: Linear perpetual liquidations via WebSocket

### Data Collected
- Exchange name
- Symbol (e.g., BTCUSDT)
- Liquidation side (LONG/SHORT)
- Liquidation value ($)
- Price and quantity
- Timestamp

### Filtering
- Only USDT pairs are monitored
- Only liquidations above the threshold are reported
- Automatic reconnection on disconnections

## Example Output

```
🚨 LIQUIDATION Binance

Symbol: BTCUSDT
Side: LONG
Volume: $50,000
Price: $45,123.45
Quantity: 1.108
Time: 14:32:15

#Binance #BTC
```

## Logging

Logs are configured to show:
- Connection status
- Liquidation alerts
- Error messages
- Reconnection attempts

## Error Handling

- Automatic WebSocket reconnection
- Telegram connection testing
- Graceful error handling and logging
- Safe shutdown on interruption

## Development

The code is modular and extensible:

- Add new exchanges by creating new WebSocket handlers
- Modify alert formatting in `telegram_handler.py`
- Adjust filtering logic in WebSocket handlers
- Add new notification channels easily

## License

This project is for educational and personal use.