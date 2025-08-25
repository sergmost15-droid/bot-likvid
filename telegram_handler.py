"""
Telegram bot handler for sending liquidation alerts
"""
import asyncio
from datetime import datetime
from typing import Dict, Any, Optional
from telegram import Bot
from telegram.error import TelegramError
from logger_config import logger

class TelegramHandler:
    """Handles Telegram bot operations for sending liquidation alerts"""
    
    def __init__(self, bot_token: str, chat_id: str):
        self.bot_token = bot_token
        self.chat_id = str(chat_id)
        self.telegram_bot: Optional[Bot] = None
        self.is_connected = False
        
    async def setup(self) -> bool:
        """Setup and test Telegram bot connection"""
        try:
            self.telegram_bot = Bot(token=self.bot_token)
            
            # Test connection
            if await self._test_connection():
                if await self._test_send_message():
                    self.is_connected = True
                    logger.info("✅ Telegram bot successfully configured!")
                    return True
                else:
                    logger.error("❌ Bot cannot send messages")
                    self.is_connected = False
            else:
                logger.error("❌ Failed to connect to Telegram API")
                self.is_connected = False
                
        except Exception as e:
            logger.error(f"❌ Telegram setup error: {e}")
            self.is_connected = False
            
        return False
    
    async def _test_connection(self) -> bool:
        """Test connection to Telegram API"""
        try:
            bot_info = await self.telegram_bot.get_me()
            logger.info(f"✅ Connected to Telegram successfully. Bot: @{bot_info.username}")
            return True
        except TelegramError as e:
            logger.error(f"❌ Telegram connection error: {e}")
            return False
        except Exception as e:
            logger.error(f"❌ Unknown Telegram error: {e}")
            return False
    
    async def _test_send_message(self) -> bool:
        """Test message sending capability"""
        try:
            await self.telegram_bot.send_message(
                chat_id=self.chat_id,
                text="✅ Test message from Liquidation Monitor\nContract display test: BTCUSDT",
                parse_mode=None
            )
            logger.info("✅ Test message sent successfully!")
            return True
        except TelegramError as e:
            logger.error(f"❌ Message sending error: {e}")
            return False
        except Exception as e:
            logger.error(f"❌ Unknown error during message sending: {e}")
            return False
    
    async def send_liquidation_alert(self, signal: Dict[str, Any]) -> bool:
        """Send liquidation alert to Telegram"""
        if not self.is_connected:
            logger.warning("⚠️ Telegram not connected")
            return False
            
        try:
            message = self._format_liquidation_message(signal)
            
            await self.telegram_bot.send_message(
                chat_id=self.chat_id,
                text=message
            )
            logger.info("✅ Message sent to Telegram")
            return True
            
        except Exception as e:
            logger.error(f"❌ Error sending to Telegram: {e}")
            return False
    
    def _format_liquidation_message(self, signal: Dict[str, Any]) -> str:
        """Format liquidation signal into Telegram message"""
        timestamp = datetime.fromisoformat(signal['timestamp']).strftime('%H:%M:%S')
        base_symbol = signal['symbol'].replace('USDT', '')
        
        message = f"""
🚨 LIQUIDATION {signal['exchange']}

Symbol: {signal['symbol']}
Side: {signal['side']}
Volume: ${signal['value']:,.0f}
Price: ${signal['price']:,.2f}
Quantity: {signal['quantity']:,.2f}
Time: {timestamp}

#{signal['exchange']} #{base_symbol}
        """
        return message.strip()