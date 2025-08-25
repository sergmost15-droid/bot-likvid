#!/usr/bin/env python3
"""
Quick start script for Liquidation Monitor
This is equivalent to your original script but with better organization
"""
import asyncio

# For Jupyter notebook compatibility
try:
    import nest_asyncio
    nest_asyncio.apply()
except ImportError:
    pass

from main import app

async def quick_start():
    """Quick start with default settings"""
    
    # Your original settings
    TELEGRAM_BOT_TOKEN = "8278300182:AAFXQhZseW0A585RUFnLNU-h5zHlzncpvBw"
    TELEGRAM_CHAT_ID = "46437"
    LIQUIDATION_THRESHOLD = 10000  # $10,000
    
    print("🚀 Quick Starting Liquidation Monitor...")
    
    # Setup
    success = await app.setup(
        bot_token=TELEGRAM_BOT_TOKEN,
        chat_id=TELEGRAM_CHAT_ID,
        threshold=LIQUIDATION_THRESHOLD
    )
    
    if success:
        # Start monitoring
        app.start()
        print("✅ Monitoring started! Only USDT pairs on Binance and Bybit")
        
        # Show status
        app.status()
        
        return app
    else:
        print("❌ Failed to start monitoring")
        return None

# For Jupyter/interactive execution
if __name__ == "__main__":
    # Run the quick start
    monitor_app = asyncio.run(quick_start())
    
    # Keep running until interrupted
    try:
        asyncio.get_event_loop().run_forever()
    except KeyboardInterrupt:
        print("\n🛑 Stopping monitor...")
        if monitor_app:
            monitor_app.stop()
else:
    # For Jupyter notebook
    print("📚 Quick start module loaded")
    print("Run: monitor_app = await quick_start()")