"""
Main Liquidation Monitor class
"""
import asyncio
from typing import List, Dict, Any, Optional
import requests

from config import Config
from logger_config import logger
from telegram_handler import TelegramHandler
from websocket_handlers import BinanceWebSocketHandler, BybitWebSocketHandler

class LiquidationMonitor:
    """Main liquidation monitoring class"""
    
    def __init__(self):
        self.liquidation_threshold = Config.DEFAULT_LIQUIDATION_THRESHOLD
        self.is_monitoring = False
        self.monitor_task: Optional[asyncio.Task] = None
        self.websocket_handlers: List = []
        self.liquidation_history: List[Dict[str, Any]] = []
        self.telegram_handler: Optional[TelegramHandler] = None
        self.session: Optional[requests.Session] = None
        
    def set_threshold(self, threshold: float):
        """Set liquidation threshold"""
        self.liquidation_threshold = threshold
        logger.info(f"✅ Liquidation threshold set: ${threshold:,.0f}")
    
    async def setup_telegram(self, bot_token: str, chat_id: str) -> bool:
        """Setup Telegram bot with connection testing"""
        self.telegram_handler = TelegramHandler(bot_token, chat_id)
        success = await self.telegram_handler.setup()
        return success
    
    def start_monitoring(self, threshold: Optional[float] = None):
        """Start liquidation monitoring"""
        if threshold:
            self.set_threshold(threshold)
            
        if not self.is_monitoring:
            self.is_monitoring = True
            self.session = requests.Session()
            self.monitor_task = asyncio.create_task(self._monitor_loop())
            
            logger.info("🚀 Liquidation monitoring started!")
            logger.info(f"📊 Threshold: ${self.liquidation_threshold:,.0f}")
            telegram_status = "✅ Connected" if (self.telegram_handler and self.telegram_handler.is_connected) else "❌ Not connected"
            logger.info(f"📱 Telegram: {telegram_status}")
            logger.info("🌐 Monitoring: Binance USDT, Bybit USDT")
        else:
            logger.warning("⚠️ Monitoring is already running")
    
    def stop_monitoring(self):
        """Stop liquidation monitoring"""
        if self.is_monitoring:
            self.is_monitoring = False
            
            # Cancel main monitor task
            if self.monitor_task:
                self.monitor_task.cancel()
            
            # Stop all WebSocket handlers
            for handler in self.websocket_handlers:
                handler.stop_monitoring()
            
            self.websocket_handlers.clear()
            
            if self.session:
                self.session.close()
                
            logger.info("🛑 Monitoring stopped")
        else:
            logger.warning("⚠️ Monitoring was not running")
    
    async def _process_signal(self, signal: Dict[str, Any]):
        """Process liquidation signal"""
        if signal['value'] >= self.liquidation_threshold:
            # Add to history
            self.liquidation_history.append(signal)
            
            # Send signal
            await self._send_signal(signal)
            
            # Console output
            logger.info(f"🚨 {signal['exchange']}: {signal['symbol']} {signal['side']} ${signal['value']:,.0f}")
    
    async def _send_signal(self, signal: Dict[str, Any]):
        """Send liquidation signal"""
        # Console message
        message = f"""
🚨 **LIQUIDATION {signal['exchange']}** 🚨

**Symbol:** {signal['symbol']}
**Side:** {signal['side']}
**Volume:** ${signal['value']:,.0f}
**Price:** ${signal['price']:,.2f}
**Quantity:** {signal['quantity']:,.2f}
**Time:** {signal['timestamp']}

#{signal['exchange']} #{signal['symbol'].replace('USDT', '')}
        """
        print(message)
        
        # Telegram message
        if self.telegram_handler and self.telegram_handler.is_connected:
            await self.telegram_handler.send_liquidation_alert(signal)
    
    async def _monitor_loop(self):
        """Main monitoring loop"""
        try:
            # Initialize WebSocket handlers
            binance_handler = BinanceWebSocketHandler(self._process_signal)
            bybit_handler = BybitWebSocketHandler(self._process_signal)
            
            self.websocket_handlers = [binance_handler, bybit_handler]
            
            # Start monitoring on both handlers
            binance_handler.is_monitoring = True
            bybit_handler.is_monitoring = True
            
            # Create tasks for both exchanges
            binance_task = asyncio.create_task(binance_handler.start_monitoring())
            bybit_task = asyncio.create_task(bybit_handler.start_monitoring())
            
            # Wait for both tasks
            await asyncio.gather(binance_task, bybit_task)
            
        except asyncio.CancelledError:
            logger.info("Monitoring cancelled")
        except Exception as e:
            logger.error(f"Monitor loop error: {e}")
    
    def get_history(self) -> List[Dict[str, Any]]:
        """Get liquidation history"""
        return self.liquidation_history
    
    def get_stats(self) -> Dict[str, Any]:
        """Get monitoring statistics"""
        total_liquidations = len(self.liquidation_history)
        total_volume = sum(signal['value'] for signal in self.liquidation_history)
        
        stats = {
            'total_liquidations': total_liquidations,
            'total_volume': total_volume,
            'threshold': self.liquidation_threshold,
            'is_monitoring': self.is_monitoring,
            'telegram_connected': self.telegram_handler.is_connected if self.telegram_handler else False
        }
        
        return stats