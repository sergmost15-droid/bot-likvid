"""
WebSocket handlers for different exchanges
"""
import json
import asyncio
from datetime import datetime
from typing import Callable, Any, Dict
from websocket import create_connection, WebSocketConnectionClosedException

from config import Config
from logger_config import logger

class WebSocketHandler:
    """Base WebSocket handler class"""
    
    def __init__(self, exchange_name: str, ws_url: str, signal_callback: Callable):
        self.exchange_name = exchange_name
        self.ws_url = ws_url
        self.signal_callback = signal_callback
        self.is_monitoring = False
        self.reconnect_delay = Config.RECONNECT_DELAY
        
    async def start_monitoring(self):
        """Start WebSocket monitoring with auto-reconnection"""
        while self.is_monitoring:
            try:
                logger.info(f"🔗 Connecting to {self.exchange_name} WebSocket...")
                ws = create_connection(self.ws_url, timeout=Config.WEBSOCKET_TIMEOUT)
                
                # Exchange-specific setup
                await self._setup_connection(ws)
                logger.info(f"✅ Connected to {self.exchange_name} WebSocket")
                
                while self.is_monitoring:
                    try:
                        data = ws.recv()
                        await self._process_message(data)
                    except WebSocketConnectionClosedException:
                        logger.warning(f"❌ {self.exchange_name} connection lost")
                        break
                    except Exception as e:
                        logger.error(f"{self.exchange_name} WS error: {e}")
                        await asyncio.sleep(5)
                
                ws.close()
                
                if self.is_monitoring:
                    logger.info(f"⏳ Reconnecting to {self.exchange_name} in {self.reconnect_delay} seconds...")
                    await asyncio.sleep(self.reconnect_delay)
                    
            except Exception as e:
                logger.error(f"Failed to connect to {self.exchange_name} WS: {e}")
                if self.is_monitoring:
                    logger.info(f"⏳ Reconnecting to {self.exchange_name} in {self.reconnect_delay} seconds...")
                    await asyncio.sleep(self.reconnect_delay)
    
    async def _setup_connection(self, ws):
        """Exchange-specific connection setup - override in subclasses"""
        pass
    
    async def _process_message(self, data: str):
        """Process received message - override in subclasses"""
        raise NotImplementedError
    
    def stop_monitoring(self):
        """Stop monitoring"""
        self.is_monitoring = False


class BinanceWebSocketHandler(WebSocketHandler):
    """Binance WebSocket handler for liquidation monitoring"""
    
    def __init__(self, signal_callback: Callable):
        super().__init__("Binance", Config.BINANCE_WS_URL, signal_callback)
    
    async def _process_message(self, data: str):
        """Process Binance liquidation data"""
        try:
            liquidation_data = json.loads(data)
            order_data = liquidation_data['o']
            
            symbol = order_data['s']
            side = order_data['S']
            quantity = float(order_data['q'])
            price = float(order_data['ap'])
            liquidation_value = quantity * price
            
            # Filter: only USDT pairs
            if not any(symbol.endswith(quote) for quote in Config.SUPPORTED_QUOTE_CURRENCIES):
                return
                
            signal = {
                'exchange': 'Binance',
                'symbol': symbol,
                'side': 'LONG' if side == 'SELL' else 'SHORT',
                'quantity': quantity,
                'price': price,
                'value': liquidation_value,
                'timestamp': datetime.now().isoformat(),
                'type': 'REALTIME'
            }
            
            await self.signal_callback(signal)
                
        except Exception as e:
            logger.error(f"Error processing Binance data: {e}")


class BybitWebSocketHandler(WebSocketHandler):
    """Bybit WebSocket handler for liquidation monitoring"""
    
    def __init__(self, signal_callback: Callable):
        super().__init__("Bybit", Config.BYBIT_WS_URL, signal_callback)
    
    async def _setup_connection(self, ws):
        """Setup Bybit WebSocket subscription"""
        subscribe_msg = {
            "op": "subscribe",
            "args": ["liquidation.ALL"]
        }
        ws.send(json.dumps(subscribe_msg))
    
    async def _process_message(self, data: str):
        """Process Bybit liquidation data"""
        try:
            message = json.loads(data)
            
            if 'topic' not in message or 'liquidation' not in message['topic']:
                return
                
            for record in message['data']:
                symbol = record['symbol']
                side = record['side']
                size = float(record['size'])
                price = float(record['price'])
                liquidation_value = size * price
                
                # Filter: only USDT pairs
                if not any(symbol.endswith(quote) for quote in Config.SUPPORTED_QUOTE_CURRENCIES):
                    continue
                
                signal = {
                    'exchange': 'Bybit',
                    'symbol': symbol,
                    'side': side.upper(),
                    'quantity': size,
                    'price': price,
                    'value': liquidation_value,
                    'timestamp': datetime.now().isoformat(),
                    'type': 'REALTIME'
                }
                
                await self.signal_callback(signal)
                    
        except Exception as e:
            logger.error(f"Error processing Bybit data: {e}")