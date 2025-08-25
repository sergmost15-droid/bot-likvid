import os
import asyncio
import json
import logging
from datetime import datetime
from typing import Any, AsyncIterator, Dict, List

import nest_asyncio
import websockets
from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import TelegramError


# Enable nested event loops (useful for notebooks); harmless in scripts
nest_asyncio.apply()


logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
)
logger = logging.getLogger("liquidation_monitor")


class LiquidationMonitor:
    def __init__(self, liquidation_threshold: float = 1_000_000) -> None:
        self.liquidation_threshold = liquidation_threshold
        self.is_monitoring = False
        self.monitor_task: asyncio.Task | None = None
        self.telegram_bot: Bot | None = None
        self.chat_id: str | None = None
        self.telegram_connected = False
        self.reconnect_delay_seconds = 10

        self._binance_task: asyncio.Task | None = None
        self._bybit_task: asyncio.Task | None = None

        # history buffer (in-memory)
        self.liquidation_history: List[Dict[str, Any]] = []

    def set_threshold(self, threshold: float) -> None:
        self.liquidation_threshold = threshold
        logger.info("Порог ликвидации установлен: $%s", f"{threshold:,.0f}")

    async def setup_telegram(self, bot_token: str, chat_id: str) -> None:
        """Asynchronously set up Telegram bot and validate send capability."""
        try:
            self.telegram_bot = Bot(token=bot_token)
            self.chat_id = str(chat_id)

            # Connection test
            bot_info = await self.telegram_bot.get_me()
            logger.info("Подключение к Telegram успешно. Бот: @%s", bot_info.username)

            # Send test message
            await self.telegram_bot.send_message(
                chat_id=self.chat_id,
                text=(
                    "✅ Тестовое сообщение от Liquidation Monitor\n"
                    "Проверка отображения контрактов: BTCUSDT"
                ),
            )
            self.telegram_connected = True
            logger.info("Telegram бот полностью настроен!")
        except TelegramError as exc:
            logger.error("Ошибка настройки Telegram: %s", exc)
            self.telegram_connected = False
        except Exception as exc:  # noqa: BLE001
            logger.error("Неизвестная ошибка Telegram: %s", exc)
            self.telegram_connected = False

    async def start_monitoring(self, threshold: float | None = None) -> None:
        if threshold is not None:
            self.set_threshold(threshold)

        if self.is_monitoring:
            logger.warning("Мониторинг уже запущен")
            return

        self.is_monitoring = True
        logger.info("🚀 Мониторинг ликвидаций запущен! Порог: $%s", f"{self.liquidation_threshold:,.0f}")
        logger.info("📱 Telegram: %s", "✅ Подключен" if self.telegram_connected else "❌ Не подключен")
        logger.info("🌐 Мониторятся: Binance USDT, Bybit USDT")

        # Launch tasks
        self._binance_task = asyncio.create_task(self._binance_ws_loop(), name="binance-ws")
        self._bybit_task = asyncio.create_task(self._bybit_ws_loop(), name="bybit-ws")

        # Keep a parent task to await both
        async def _gather() -> None:
            try:
                await asyncio.gather(self._binance_task, self._bybit_task)
            except asyncio.CancelledError:
                logger.info("Мониторинг остановлен")
            except Exception as exc:  # noqa: BLE001
                logger.error("Monitor loop error: %s", exc)

        self.monitor_task = asyncio.create_task(_gather(), name="monitor-gather")

    async def stop_monitoring(self) -> None:
        if not self.is_monitoring:
            logger.warning("Мониторинг не был запущен")
            return

        self.is_monitoring = False
        for task in (self._binance_task, self._bybit_task, self.monitor_task):
            if task and not task.done():
                task.cancel()
        logger.info("🛑 Мониторинг остановлен")

    # ---------------------
    # Binance
    # ---------------------
    async def _binance_ws_loop(self) -> None:
        """WebSocket monitor for Binance Futures USDT pairs (force orders)."""
        # Two commonly used endpoints; we'll try the first and fall back
        ws_urls = [
            "wss://fstream.binance.com/stream?streams=!forceOrder@arr",
            "wss://fstream.binance.com/ws/!forceOrder@arr",
        ]

        while self.is_monitoring:
            for ws_url in ws_urls:
                if not self.is_monitoring:
                    break
                try:
                    logger.info("🔗 Подключаемся к Binance WebSocket: %s", ws_url)
                    async with websockets.connect(
                        ws_url,
                        ping_interval=20,
                        ping_timeout=20,
                        max_queue=1024,
                    ) as ws:
                        logger.info("✅ Подключение к Binance WebSocket установлено")
                        async for raw_message in ws:
                            try:
                                message = json.loads(raw_message)
                            except json.JSONDecodeError:
                                continue

                            async for order in self._iter_binance_orders(message):
                                await self._process_binance_order(order)

                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    logger.error("Binance WS error: %s", exc)
                if self.is_monitoring:
                    logger.info(
                        "⏳ Переподключение к Binance через %s сек...",
                        self.reconnect_delay_seconds,
                    )
                    await asyncio.sleep(self.reconnect_delay_seconds)

    async def _iter_binance_orders(self, message: Dict[str, Any]) -> AsyncIterator[Dict[str, Any]]:
        """Yield raw order objects `o` from various Binance stream payload shapes."""
        # Shapes to support:
        # 1) {"stream": "!forceOrder@arr", "data": [{"o": {...}}, ...]}
        # 2) {"e": "forceOrder", "o": {...}}
        # 3) [{"e": "forceOrder", "o": {...}}, ...]
        data_obj: Any = message
        if isinstance(message, dict) and "data" in message:
            data_obj = message["data"]

        if isinstance(data_obj, list):
            for item in data_obj:
                if isinstance(item, dict) and "o" in item:
                    yield item["o"]
        elif isinstance(data_obj, dict) and "o" in data_obj:
            yield data_obj["o"]
        elif isinstance(message, dict) and "o" in message:
            yield message["o"]
        else:
            return

    async def _process_binance_order(self, order: Dict[str, Any]) -> None:
        try:
            symbol = order.get("s")
            side = order.get("S")  # SELL means long liquidation, BUY means short liquidation
            quantity = float(order.get("q", 0.0))
            price = float(order.get("ap", 0.0))
            liquidation_value = quantity * price

            if not symbol or not symbol.endswith("USDT"):
                return

            if liquidation_value >= self.liquidation_threshold:
                signal = {
                    "exchange": "Binance",
                    "symbol": symbol,
                    "side": "LONG" if side == "SELL" else "SHORT",
                    "quantity": quantity,
                    "price": price,
                    "value": liquidation_value,
                    "timestamp": datetime.utcnow().isoformat(),
                    "type": "REALTIME",
                }
                self.liquidation_history.append(signal)
                await self._handle_signal(signal)
        except Exception as exc:  # noqa: BLE001
            logger.error("Error processing Binance data: %s", exc)

    # ---------------------
    # Bybit
    # ---------------------
    async def _bybit_ws_loop(self) -> None:
        """WebSocket monitor for Bybit USDT pairs liquidation stream (v5)."""
        ws_url = "wss://stream.bybit.com/v5/public/linear"

        while self.is_monitoring:
            try:
                logger.info("🔗 Подключаемся к Bybit WebSocket: %s", ws_url)
                async with websockets.connect(
                    ws_url,
                    ping_interval=20,
                    ping_timeout=20,
                    max_queue=1024,
                ) as ws:
                    # Subscribe to liquidation stream (ALL)
                    subscribe_msg = {
                        "op": "subscribe",
                        "args": ["liquidation.ALL"],  # Bybit v5 topic
                    }
                    await ws.send(json.dumps(subscribe_msg))
                    logger.info("✅ Подключение к Bybit WebSocket установлено")

                    async for raw_message in ws:
                        try:
                            message = json.loads(raw_message)
                        except json.JSONDecodeError:
                            continue

                        topic = message.get("topic", "")
                        if "liquidation" not in topic:
                            continue

                        data_list = message.get("data", []) or []
                        if not isinstance(data_list, list):
                            data_list = [data_list]

                        for record in data_list:
                            await self._process_bybit_record(record)

            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.error("Bybit WS error: %s", exc)
            if self.is_monitoring:
                logger.info(
                    "⏳ Переподключение к Bybit через %s сек...",
                    self.reconnect_delay_seconds,
                )
                await asyncio.sleep(self.reconnect_delay_seconds)

    async def _process_bybit_record(self, record: Dict[str, Any]) -> None:
        try:
            symbol = str(record.get("symbol", ""))
            side = str(record.get("side", "")).upper()  # BUY / SELL
            # Bybit uses strings for numeric fields
            size_str = record.get("size") or record.get("qty") or "0"
            price_str = record.get("price") or "0"
            size = float(size_str)
            price = float(price_str)
            liquidation_value = size * price

            if not symbol.endswith("USDT"):
                return

            if liquidation_value >= self.liquidation_threshold:
                # Normalize side to LONG/SHORT
                normalized_side = "LONG" if side == "SELL" else "SHORT"
                signal = {
                    "exchange": "Bybit",
                    "symbol": symbol,
                    "side": normalized_side,
                    "quantity": size,
                    "price": price,
                    "value": liquidation_value,
                    "timestamp": datetime.utcnow().isoformat(),
                    "type": "REALTIME",
                }
                self.liquidation_history.append(signal)
                await self._handle_signal(signal)
        except Exception as exc:  # noqa: BLE001
            logger.error("Error processing Bybit data: %s", exc)

    # ---------------------
    # Signal handling
    # ---------------------
    async def _handle_signal(self, signal: Dict[str, Any]) -> None:
        self._log_signal(signal)
        await self._send_telegram_message(signal)

    def _log_signal(self, signal: Dict[str, Any]) -> None:
        text = (
            f"🚨 ЛИКВИДАЦИЯ {signal['exchange']}\n\n"
            f"Символ: {signal['symbol']}\n"
            f"Сторона: {signal['side']}\n"
            f"Объем: ${signal['value']:,.0f}\n"
            f"Цена: ${signal['price']:,.2f}\n"
            f"Количество: {signal['quantity']:,.2f}\n"
            f"Время: {datetime.fromisoformat(signal['timestamp']).strftime('%H:%M:%S')}\n\n"
            f"#{signal['exchange']} #{signal['symbol'].replace('USDT', '')}"
        )
        logger.info(text)

    async def _send_telegram_message(self, signal: Dict[str, Any]) -> bool:
        if not self.telegram_connected or not self.telegram_bot or not self.chat_id:
            logger.warning("Telegram не подключен")
            return False
        try:
            # Use HTML to avoid MarkdownV2 escaping complexity
            html = (
                f"🚨 <b>ЛИКВИДАЦИЯ {signal['exchange']}</b>\n\n"
                f"<b>Символ:</b> {signal['symbol']}\n"
                f"<b>Сторона:</b> {signal['side']}\n"
                f"<b>Объем:</b> ${signal['value']:,.0f}\n"
                f"<b>Цена:</b> ${signal['price']:,.2f}\n"
                f"<b>Количество:</b> {signal['quantity']:,.2f}\n"
                f"<b>Время:</b> {datetime.fromisoformat(signal['timestamp']).strftime('%H:%M:%S')}\n\n"
                f"#{signal['exchange']} #{signal['symbol'].replace('USDT', '')}"
            )
            await self.telegram_bot.send_message(
                chat_id=self.chat_id,
                text=html,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
            logger.info("✅ Сообщение отправлено в Telegram")
            return True
        except Exception as exc:  # noqa: BLE001
            logger.error("Ошибка отправки в Telegram: %s", exc)
            return False


async def main() -> None:
    # Load config from env vars
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    threshold_env = os.getenv("LIQ_THRESHOLD_USD", "10000").strip()

    try:
        threshold = float(threshold_env)
    except ValueError:
        threshold = 10_000.0

    monitor = LiquidationMonitor(liquidation_threshold=threshold)

    if bot_token and chat_id:
        await monitor.setup_telegram(bot_token, chat_id)
    else:
        logger.warning("TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID не заданы. Отправка сообщений отключена.")

    await monitor.start_monitoring()

    # Run until cancelled (Ctrl+C)
    try:
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        pass
    except KeyboardInterrupt:
        logger.info("Остановка по запросу пользователя")
    finally:
        await monitor.stop_monitoring()


if __name__ == "__main__":
    asyncio.run(main())

