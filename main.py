#!/usr/bin/env python3
"""
Main entry point for the Liquidation Monitor
"""
import asyncio
import signal
import sys
from typing import Optional

# For Jupyter notebook compatibility
try:
    import nest_asyncio
    nest_asyncio.apply()
except ImportError:
    pass

from config import Config
from liquidation_monitor import LiquidationMonitor
from logger_config import logger

class LiquidationMonitorApp:
    """Main application class"""
    
    def __init__(self):
        self.monitor = LiquidationMonitor()
        self.running = False
        
    async def setup(self, 
                   bot_token: Optional[str] = None, 
                   chat_id: Optional[str] = None,
                   threshold: Optional[float] = None) -> bool:
        """Setup the monitoring application"""
        
        # Use provided values or defaults from config
        bot_token = bot_token or Config.TELEGRAM_BOT_TOKEN
        chat_id = chat_id or Config.TELEGRAM_CHAT_ID
        threshold = threshold or Config.DEFAULT_LIQUIDATION_THRESHOLD
        
        if not bot_token or not chat_id:
            logger.error("❌ Telegram bot token and chat ID are required!")
            logger.error("Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID environment variables")
            logger.error("or pass them as parameters to setup()")
            return False
        
        # Setup Telegram
        telegram_success = await self.monitor.setup_telegram(bot_token, chat_id)
        if not telegram_success:
            logger.warning("⚠️ Telegram setup failed, continuing without notifications")
        
        # Set threshold
        self.monitor.set_threshold(threshold)
        
        return True
    
    def start(self):
        """Start monitoring"""
        if not self.running:
            self.running = True
            self.monitor.start_monitoring()
            logger.info("✅ Monitoring started! Only USDT pairs on Binance and Bybit")
        else:
            logger.warning("⚠️ Already running")
    
    def stop(self):
        """Stop monitoring"""
        if self.running:
            self.running = False
            self.monitor.stop_monitoring()
            logger.info("🛑 Application stopped")
        else:
            logger.warning("⚠️ Not running")
    
    def status(self):
        """Show current status"""
        stats = self.monitor.get_stats()
        
        print("\n" + "="*50)
        print("📊 LIQUIDATION MONITOR STATUS")
        print("="*50)
        print(f"Status: {'🟢 Running' if stats['is_monitoring'] else '🔴 Stopped'}")
        print(f"Threshold: ${stats['threshold']:,.0f}")
        print(f"Telegram: {'✅ Connected' if stats['telegram_connected'] else '❌ Disconnected'}")
        print(f"Total Liquidations: {stats['total_liquidations']}")
        print(f"Total Volume: ${stats['total_volume']:,.0f}")
        print("="*50)
    
    def get_history(self):
        """Get liquidation history"""
        return self.monitor.get_history()

# Global app instance
app = LiquidationMonitorApp()

async def main():
    """Main function for standalone execution"""
    
    # Setup signal handlers for graceful shutdown
    def signal_handler(signum, frame):
        logger.info("Received shutdown signal...")
        app.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # Setup application
        logger.info("🚀 Starting Liquidation Monitor...")
        
        success = await app.setup()
        if not success:
            logger.error("❌ Failed to setup application")
            return
        
        # Start monitoring
        app.start()
        
        # Keep running
        try:
            while app.running:
                await asyncio.sleep(1)
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt...")
        finally:
            app.stop()
            
    except Exception as e:
        logger.error(f"❌ Application error: {e}")
        app.stop()

if __name__ == "__main__":
    # For direct execution
    asyncio.run(main())
else:
    # For Jupyter/interactive use
    logger.info("📚 Liquidation Monitor modules loaded")
    logger.info("Usage:")
    logger.info("  await app.setup()")
    logger.info("  app.start()")
    logger.info("  app.status()")
    logger.info("  app.stop()")