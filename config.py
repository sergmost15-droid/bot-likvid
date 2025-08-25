"""
Configuration settings for the Liquidation Monitor
"""
import os
from typing import Optional

class Config:
    """Configuration class for Liquidation Monitor"""
    
    # Telegram settings
    TELEGRAM_BOT_TOKEN: Optional[str] = os.getenv('TELEGRAM_BOT_TOKEN', "8278300182:AAFXQhZseW0A585RUFnLNU-h5zHlzncpvBw")
    TELEGRAM_CHAT_ID: Optional[str] = os.getenv('TELEGRAM_CHAT_ID', "46437")
    
    # Monitoring settings
    DEFAULT_LIQUIDATION_THRESHOLD: float = 10000.0  # $10,000
    RECONNECT_DELAY: int = 10  # seconds
    WEBSOCKET_TIMEOUT: int = 30  # seconds
    
    # Exchange WebSocket URLs
    BINANCE_WS_URL: str = "wss://fstream.binance.com/ws/!forceOrder@arr"
    BYBIT_WS_URL: str = "wss://stream.bybit.com/v5/public/linear"
    
    # Logging settings
    LOG_LEVEL: str = "INFO"
    LOG_FORMAT: str = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    
    # Filter settings
    SUPPORTED_QUOTE_CURRENCIES = ['USDT']  # Only monitor USDT pairs