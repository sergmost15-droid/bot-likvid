import os
import asyncio
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional

import aiohttp
from dotenv import load_dotenv


logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
)
logger = logging.getLogger(__name__)


@dataclass
class LiquidationSignal:
    exchange: str
    symbol: str
    side: str
    quantity: float
    price: float
    value: float
    timestamp: str
    type: str = "REALTIME"


class AsyncLiquidationMonitor:
    def __init__(
        self,
        liquidation_threshold: float = 1_000_000.0,
        reconnect_delay_seconds: float = 10.0,
        telegram_token: Optional[str] = None,
        telegram_chat_id: Optional[str] = None,
    ) -> None:
        self.liquidation_threshold: float = liquidation_threshold
        self.reconnect_delay_seconds: float = reconnect_delay_seconds
        self.telegram_token: Optional[str] = telegram_token
        self.telegram_chat_id: Optional[str] = telegram_chat_id

        self._http_session: Optional[aiohttp.ClientSession] = None
        self._is_running: bool = False
        self._binance_task: Optional[asyncio.Task] = None
        self._bybit_task: Optional[asyncio.Task] = None
        self._history: List[LiquidationSignal] = []

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._http_session is None or self._http_session.closed:
            self._http_session = aiohttp.ClientSession()
        return self._http_session

    def set_threshold(self, threshold: float) -> None:
        self.liquidation_threshold = threshold
        logger.info("Порог ликвидации установлен: $%s", f"{threshold:,.0f}")

    async def start(self) -> None:
        if self._is_running:
            logger.warning("Мониторинг уже запущен")
            return

        await self._ensure_session()
        self._is_running = True

        self._binance_task = asyncio.create_task(self._binance_ws_loop(), name="binance-ws")
        self._bybit_task = asyncio.create_task(self._bybit_ws_loop(), name="bybit-ws")

        logger.info("Мониторинг ликвидаций запущен!")
        logger.info("Порог: $%s", f"{self.liquidation_threshold:,.0f}")
        logger.info("Мониторятся: Binance USDT, Bybit USDT")

    async def stop(self) -> None:
        if not self._is_running:
            logger.warning("Мониторинг не был запущен")
            return

        self._is_running = False

        for task in (self._binance_task, self._bybit_task):
            if task is not None:
                task.cancel()
        self._binance_task = None
        self._bybit_task = None

        if self._http_session is not None and not self._http_session.closed:
            await self._http_session.close()
        self._http_session = None

        logger.info("Мониторинг остановлен")

    async def _binance_ws_loop(self) -> None:
        ws_url = "wss://fstream.binance.com/ws/!forceOrder@arr"

        while self._is_running:
            try:
                session = await self._ensure_session()
                logger.info("Подключаемся к Binance WebSocket…")
                async with session.ws_connect(ws_url, heartbeat=30) as ws:
                    logger.info("Подключение к Binance WebSocket установлено")
                    while self._is_running:
                        msg = await ws.receive(timeout=90)
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            payload = json.loads(msg.data)
                            if isinstance(payload, list):
                                for item in payload:
                                    await self._process_binance_event(item)
                            elif isinstance(payload, dict):
                                await self._process_binance_event(payload)
                        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("Binance WS error: %s", exc)
            finally:
                if self._is_running:
                    logger.info("Переподключение к Binance через %s сек…", self.reconnect_delay_seconds)
                    await asyncio.sleep(self.reconnect_delay_seconds)

    async def _bybit_ws_loop(self) -> None:
        ws_url = "wss://stream.bybit.com/v5/public/linear"

        while self._is_running:
            try:
                session = await self._ensure_session()
                logger.info("Подключаемся к Bybit WebSocket…")
                async with session.ws_connect(ws_url, heartbeat=30) as ws:
                    subscribe_msg = {"op": "subscribe", "args": ["liquidation.ALL"]}
                    await ws.send_json(subscribe_msg)
                    logger.info("Подключение к Bybit WebSocket установлено")

                    while self._is_running:
                        msg = await ws.receive(timeout=90)
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            data = json.loads(msg.data)
                            if isinstance(data, dict) and data.get("op") == "ping":
                                await ws.send_json({"op": "pong"})
                                continue
                            topic = data.get("topic") if isinstance(data, dict) else None
                            if topic and "liquidation" in topic:
                                await self._process_bybit_liquidations(data)
                        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("Bybit WS error: %s", exc)
            finally:
                if self._is_running:
                    logger.info("Переподключение к Bybit через %s сек…", self.reconnect_delay_seconds)
                    await asyncio.sleep(self.reconnect_delay_seconds)

    async def _process_binance_event(self, event: Dict[str, Any]) -> None:
        try:
            order = event.get("o")
            if not order:
                return

            symbol = order.get("s", "")
            side_raw = order.get("S", "")
            quantity = float(order.get("q", 0.0))
            price = float(order.get("ap", 0.0))
            total_value = quantity * price

            if not symbol.endswith("USDT"):
                return

            if total_value < self.liquidation_threshold:
                return

            side = "LONG" if side_raw == "SELL" else "SHORT"
            signal = LiquidationSignal(
                exchange="Binance",
                symbol=symbol,
                side=side,
                quantity=quantity,
                price=price,
                value=total_value,
                timestamp=datetime.now().isoformat(),
            )

            await self._handle_signal(signal)
        except Exception as exc:
            logger.error("Error processing Binance event: %s", exc)

    async def _process_bybit_liquidations(self, message: Dict[str, Any]) -> None:
        try:
            records: List[Dict[str, Any]] = message.get("data", []) or []
            for record in records:
                symbol = str(record.get("symbol", ""))
                side_raw = str(record.get("side", "")).upper()
                size_str = record.get("size", 0)
                price_str = record.get("price", 0)

                try:
                    size = float(size_str)
                    price = float(price_str)
                except Exception:
                    continue

                total_value = size * price

                if not symbol.endswith("USDT"):
                    continue

                if total_value < self.liquidation_threshold:
                    continue

                side = side_raw
                signal = LiquidationSignal(
                    exchange="Bybit",
                    symbol=symbol,
                    side=side,
                    quantity=size,
                    price=price,
                    value=total_value,
                    timestamp=datetime.now().isoformat(),
                )

                await self._handle_signal(signal)
        except Exception as exc:
            logger.error("Error processing Bybit data: %s", exc)

    async def _handle_signal(self, signal: LiquidationSignal) -> None:
        self._history.append(signal)
        text = (
            f"\n🚨 ЛИКВИДАЦИЯ {signal.exchange}\n\n"
            f"Символ: {signal.symbol}\n"
            f"Сторона: {signal.side}\n"
            f"Объем: ${signal.value:,.0f}\n"
            f"Цена: ${signal.price:,.2f}\n"
            f"Количество: {signal.quantity:,.2f}\n"
            f"Время: {datetime.fromisoformat(signal.timestamp).strftime('%H:%M:%S')}\n\n"
            f"#{signal.exchange} #{signal.symbol.replace('USDT', '')}\n"
        )
        print(text)
        await self._send_telegram_message(text)

    async def _send_telegram_message(self, text: str) -> bool:
        if not self.telegram_token or not self.telegram_chat_id:
            logger.warning("Telegram не настроен: отсутствует токен или chat_id")
            return False

        try:
            session = await self._ensure_session()
            url = f"https://api.telegram.org/bot{self.telegram_token}/sendMessage"
            payload = {"chat_id": self.telegram_chat_id, "text": text}
            async with session.post(url, json=payload, timeout=15) as resp:
                ok = resp.status == 200
                if not ok:
                    body = await resp.text()
                    logger.error("Ошибка Telegram API: %s - %s", resp.status, body)
                else:
                    logger.info("Сообщение отправлено в Telegram")
                return ok
        except Exception as exc:
            logger.error("Ошибка отправки в Telegram: %s", exc)
            return False

    async def verify_telegram(self) -> bool:
        if not self.telegram_token:
            logger.warning("Токен Telegram отсутствует")
            return False

        try:
            session = await self._ensure_session()
            url = f"https://api.telegram.org/bot{self.telegram_token}/getMe"
            async with session.get(url, timeout=10) as resp:
                if resp.status != 200:
                    logger.error("Не удалось подключиться к Telegram API: %s", resp.status)
                    return False
                data = await resp.json()
                if not data.get("ok"):
                    logger.error("Ответ Telegram API не ok: %s", data)
                    return False
                username = data.get("result", {}).get("username", "?")
                logger.info("Подключение к Telegram успешно. Бот: @%s", username)
                return True
        except Exception as exc:
            logger.error("Ошибка проверки Telegram: %s", exc)
            return False


async def main() -> None:
    load_dotenv()
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    threshold_env = os.getenv("LIQUIDATION_THRESHOLD", "10000")
    reconnect_env = os.getenv("RECONNECT_DELAY", "10")

    try:
        threshold = float(threshold_env)
    except Exception:
        threshold = 10_000.0

    try:
        reconnect_delay = float(reconnect_env)
    except Exception:
        reconnect_delay = 10.0

    monitor = AsyncLiquidationMonitor(
        liquidation_threshold=threshold,
        reconnect_delay_seconds=reconnect_delay,
        telegram_token=token,
        telegram_chat_id=chat_id,
    )

    if token and chat_id:
        await monitor.verify_telegram()
    else:
        logger.info("Telegram не настроен (переменные окружения TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID)")

    await monitor.start()

    try:
        while True:
            await asyncio.sleep(3600)
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await monitor.stop()


if __name__ == "__main__":
    asyncio.run(main())

