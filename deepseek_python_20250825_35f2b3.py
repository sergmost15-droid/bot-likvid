import asyncio
import json
import logging
import time
from datetime import datetime
import requests
import pandas as pd
from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import TelegramError
from websocket import create_connection, WebSocketConnectionClosedException
import nest_asyncio

# Включаем поддержку asyncio в Jupyter
nest_asyncio.apply()

# Настройка логирования
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

class LiquidationMonitor:
    def __init__(self):
        self.liquidation_threshold = 1000000
        self.is_monitoring = False
        self.monitor_task = None
        self.websocket_connections = []
        self.liquidation_history = []
        self.telegram_bot = None
        self.chat_id = None
        self.session = None
        self.telegram_connected = False
        self.reconnect_delay = 10
        
    def set_threshold(self, threshold: float):
        self.liquidation_threshold = threshold
        print(f"✅ Порог ликвидации установлен: ${threshold:,.0f}")
    
    def setup_telegram(self, bot_token: str, chat_id: str):
        """Настройка Telegram бота с проверкой подключения"""
        try:
            self.telegram_bot = Bot(token=bot_token)
            self.chat_id = str(chat_id)
            
            test_result = asyncio.run(self._test_telegram_connection())
            if test_result:
                send_test = asyncio.run(self._test_telegram_send())
                if send_test:
                    self.telegram_connected = True
                    print("✅ Telegram бот полностью настроен!")
                else:
                    print("❌ Бот не может отправлять сообщения")
                    self.telegram_connected = False
            else:
                print("❌ Не удалось подключиться к Telegram API")
                self.telegram_connected = False
                
        except Exception as e:
            print(f"❌ Ошибка настройки Telegram: {e}")
            self.telegram_connected = False
    
    async def _test_telegram_connection(self):
        """Проверка подключения к Telegram API"""
        try:
            bot_info = await self.telegram_bot.get_me()
            print(f"✅ Подключение к Telegram успешно. Бот: @{bot_info.username}")
            return True
        except TelegramError as e:
            print(f"❌ Ошибка подключения к Telegram: {e}")
            return False
        except Exception as e:
            print(f"❌ Неизвестная ошибка Telegram: {e}")
            return False
    
    async def _test_telegram_send(self):
        """Проверка возможности отправки сообщений"""
        try:
            await self.telegram_bot.send_message(
                chat_id=self.chat_id,
                text="✅ Тестовое сообщение от Liquidation Monitor\nПроверка отображения контрактов: BTCUSDT",
                parse_mode=None
            )
            print("✅ Тестовое сообщение успешно отправлено!")
            return True
        except TelegramError as e:
            print(f"❌ Ошибка отправки сообщения: {e}")
            return False
        except Exception as e:
            print(f"❌ Неизвестная ошибка при отправке: {e}")
            return False
    
    def start_monitoring(self, threshold: float = None):
        if threshold:
            self.set_threshold(threshold)
            
        if not self.is_monitoring:
            self.is_monitoring = True
            self.session = requests.Session()
            self.monitor_task = asyncio.create_task(self._monitor_loop())
            print("🚀 Мониторинг ликвидаций запущен!")
            print(f"📊 Порог: ${self.liquidation_threshold:,.0f}")
            print(f"📱 Telegram: {'✅ Подключен' if self.telegram_connected else '❌ Не подключен'}")
            print("🌐 Мониторятся: Binance USDT, Bybit USDT")
        else:
            print("⚠️ Мониторинг уже запущен")
    
    def stop_monitoring(self):
        if self.is_monitoring:
            self.is_monitoring = False
            if self.monitor_task:
                self.monitor_task.cancel()
            for ws in self.websocket_connections:
                try:
                    ws.close()
                except:
                    pass
            self.websocket_connections.clear()
            print("🛑 Мониторинг остановлен")
        else:
            print("⚠️ Мониторинг не был запущен")
    
    async def _binance_websocket_monitor(self):
        """WebSocket мониторинг Binance для USDT пар"""
        ws_url = "wss://fstream.binance.com/ws/!forceOrder@arr"
        
        while self.is_monitoring:
            try:
                print("🔗 Подключаемся к Binance WebSocket...")
                ws = create_connection(ws_url, timeout=30)
                self.websocket_connections.append(ws)
                print("✅ Подключение к Binance WebSocket установлено")
                
                while self.is_monitoring:
                    try:
                        data = ws.recv()
                        liquidation_data = json.loads(data)
                        await self._process_binance_realtime(liquidation_data)
                    except WebSocketConnectionClosedException:
                        print("❌ Соединение Binance разорвано")
                        break
                    except Exception as e:
                        logger.error(f"Binance WS error: {e}")
                        await asyncio.sleep(5)
                
                ws.close()
                if ws in self.websocket_connections:
                    self.websocket_connections.remove(ws)
                    
                print(f"⏳ Переподключение к Binance через {self.reconnect_delay} сек...")
                await asyncio.sleep(self.reconnect_delay)
                    
            except Exception as e:
                logger.error(f"Failed to connect to Binance WS: {e}")
                print(f"⏳ Переподключение к Binance через {self.reconnect_delay} сек...")
                await asyncio.sleep(self.reconnect_delay)
    
    async def _bybit_websocket_monitor(self):
        """WebSocket мониторинг Bybit для USDT пар"""
        ws_url = "wss://stream.bybit.com/v5/public/linear"
        
        while self.is_monitoring:
            try:
                print("🔗 Подключаемся к Bybit WebSocket...")
                ws = create_connection(ws_url, timeout=30)
                self.websocket_connections.append(ws)
                
                # Подписка на ликвидации для всех USDT пар
                subscribe_msg = {
                    "op": "subscribe",
                    "args": ["liquidation.ALL"]
                }
                ws.send(json.dumps(subscribe_msg))
                print("✅ Подключение к Bybit WebSocket установлено")
                
                while self.is_monitoring:
                    try:
                        data = ws.recv()
                        message = json.loads(data)
                        if 'topic' in message and 'liquidation' in message['topic']:
                            await self._process_bybit_realtime(message)
                    except WebSocketConnectionClosedException:
                        print("❌ Соединение Bybit разорвано")
                        break
                    except Exception as e:
                        logger.error(f"Bybit WS error: {e}")
                        await asyncio.sleep(5)
                
                ws.close()
                if ws in self.websocket_connections:
                    self.websocket_connections.remove(ws)
                    
                print(f"⏳ Переподключение к Bybit через {self.reconnect_delay} сек...")
                await asyncio.sleep(self.reconnect_delay)
                    
            except Exception as e:
                logger.error(f"Failed to connect to Bybit WS: {e}")
                print(f"⏳ Переподключение к Bybit через {self.reconnect_delay} сек...")
                await asyncio.sleep(self.reconnect_delay)
    
    async def _process_binance_realtime(self, data):
        """Обработка данных Binance - только USDT пары"""
        try:
            order_data = data['o']
            symbol = order_data['s']
            side = order_data['S']
            quantity = float(order_data['q'])
            price = float(order_data['ap'])
            liquidation_value = quantity * price
            
            # ФИЛЬТР: только USDT пары
            if not symbol.endswith('USDT'):
                return
                
            if liquidation_value >= self.liquidation_threshold:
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
                
                self.liquidation_history.append(signal)
                await self._send_signal(signal)
                print(f"🚨 Binance: {symbol} {side} ${liquidation_value:,.0f}")
                
        except Exception as e:
            logger.error(f"Error processing Binance data: {e}")
    
    async def _process_bybit_realtime(self, data):
        """Обработка данных Bybit - только USDT пары"""
        try:
            for record in data['data']:
                symbol = record['symbol']
                side = record['side']
                size = float(record['size'])
                price = float(record['price'])
                liquidation_value = size * price
                
                # ФИЛЬТР: только USDT пары
                if not symbol.endswith('USDT'):
                    continue
                
                if liquidation_value >= self.liquidation_threshold:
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
                    
                    self.liquidation_history.append(signal)
                    await self._send_signal(signal)
                    print(f"🚨 Bybit: {symbol} {side} ${liquidation_value:,.0f}")
                    
        except Exception as e:
            logger.error(f"Error processing Bybit data: {e}")
    
    async def _send_signal(self, signal):
        """Отправка сигнала"""
        message = f"""
🚨 **ЛИКВИДАЦИЯ {signal['exchange']}** 🚨

**Символ:** {signal['symbol']}
**Сторона:** {signal['side']}
**Объем:** ${signal['value']:,.0f}
**Цена:** ${signal['price']:,.2f}
**Количество:** {signal['quantity']:,.2f}
**Время:** {datetime.fromisoformat(signal['timestamp']).strftime('%H:%M:%S')}

#{signal['exchange']} #{signal['symbol'].replace('USDT', '')}
        """
        print(message)
        await self._send_telegram_message(signal)
    
    async def _send_telegram_message(self, signal):
        """Отправка сообщения в Telegram с правильным отображением контракта"""
        if not self.telegram_connected:
            print("⚠️ Telegram не подключен")
            return False
            
        try:
            # Правильное формирование сообщения с данными из signal
            message = f"""
🚨 ЛИКВИДАЦИЯ {signal['exchange']}

Символ: {signal['symbol']}
Сторона: {signal['side']}
Объем: ${signal['value']:,.0f}
Цена: ${signal['price']:,.2f}
Количество: {signal['quantity']:,.2f}
Время: {datetime.fromisoformat(signal['timestamp']).strftime('%H:%M:%S')}

#{signal['exchange']} #{signal['symbol'].replace('USDT', '')}
            """
            
            await self.telegram_bot.send_message(
                chat_id=self.chat_id,
                text=message
            )
            print("✅ Сообщение отправлено в Telegram")
            return True
            
        except Exception as e:
            print(f"❌ Ошибка отправки в Telegram: {e}")
            return False
    
    async def _monitor_loop(self):
        """Основной цикл мониторинга"""
        binance_task = asyncio.create_task(self._binance_websocket_monitor())
        bybit_task = asyncio.create_task(self._bybit_websocket_monitor())
        
        try:
            await asyncio.gather(binance_task, bybit_task)
        except asyncio.CancelledError:
            print("Мониторинг остановлен")
        except Exception as e:
            logger.error(f"Monitor loop error: {e}")

# Создаем экземпляр монитора
monitor = LiquidationMonitor()

# Ваши настройки
TELEGRAM_BOT_TOKEN = "8278300182:AAFXQhZseW0A585RUFnLNU-h5zHlzncpvBw"
TELEGRAM_CHAT_ID = "46437"

# Настройка
monitor.setup_telegram(TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID)

# Запуск с порогом $10,000
monitor.start_monitoring(10000)

print("✅ Мониторинг запущен! Только USDT пары на Binance и Bybit")