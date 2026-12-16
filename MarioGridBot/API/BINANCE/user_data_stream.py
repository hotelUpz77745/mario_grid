# Path: MarioGridBot/API/BINANCE/user_data_stream.py
# Role: Binance Futures User Data Stream (ListenKeyManager + парсеры ACCOUNT_UPDATE и ORDER_TRADE_UPDATE как в HRON_3)

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple

import aiohttp

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import UserDataStreamConfig
from MarioGridBot.CORE.events import OrderTradeUpdateEvent, PositionUpdateEvent


class BinanceListenKeyManager:
    """Менеджер создания и продления listenKey Binance USD-M Futures (< 30 мин, по образцу HRON_3)."""

    def __init__(
        self,
        api_key: str,
        base_url: str,
        keepalive_interval_sec: float,
        session: aiohttp.ClientSession,
        on_invalid_key: Optional[Callable[[], None]] = None,
        retry_delay_sec: float = 5.0,
    ):
        self.api_key = api_key
        self.listen_key_url = f"{base_url.rstrip('/')}/fapi/v1/listenKey"
        self.keepalive_interval_sec = float(keepalive_interval_sec)
        self.session = session
        self.on_invalid_key = on_invalid_key
        self.retry_delay_sec = max(0.0, float(retry_delay_sec))
        self.listen_key: Optional[str] = None
        self._task: Optional[asyncio.Task[None]] = None
        self._consecutive_failures: int = 0
        self.logger = UnifiedLogger("BinanceListenKeyMgr")

    async def create(self) -> str:
        headers = {"X-MBX-APIKEY": self.api_key}
        async with self.session.post(self.listen_key_url, headers=headers) as resp:
            data = await resp.json()
            if not isinstance(data, dict) or "listenKey" not in data:
                raise ValueError(f"Binance listenKey rejected: {data}")
            self.listen_key = str(data["listenKey"])

        async with self.session.put(self.listen_key_url, headers=headers):
            pass

        self.logger.info(f"listenKey created & activated: {self.listen_key[:6]}...")
        return self.listen_key

    async def keepalive_once(self) -> Tuple[bool, bool]:
        """Продлевает listenKey; возвращает (ok, fatal_invalid). При 4xx/-1125 или >=2 сбоях триггерит реконнект."""
        headers = {"X-MBX-APIKEY": self.api_key}
        try:
            async with self.session.put(self.listen_key_url, headers=headers) as resp:
                code_val: Optional[int] = None
                try:
                    data = await resp.json(content_type=None)
                    if isinstance(data, dict) and "code" in data:
                        code_val = int(data["code"])
                except Exception:
                    pass
                if resp.status == 200 and (code_val is None or code_val >= 0):
                    self._consecutive_failures = 0
                    return True, False
                self.logger.warning(f"listenKey keepalive rejected: HTTP {resp.status} code={code_val}")
                if resp.status in (400, 401, 403, 404) or code_val == -1125:
                    if self.on_invalid_key is not None:
                        self.on_invalid_key()
                    return False, True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.logger.warning(f"listenKey keepalive failed: {exc}")

        self._consecutive_failures += 1
        if self._consecutive_failures >= 2:
            self.logger.error("listenKey keepalive failed twice -> forcing UDS reconnect")
            if self.on_invalid_key is not None:
                self.on_invalid_key()
            return False, True
        return False, False

    async def _keepalive_loop(self) -> None:
        sleep_sec = self.keepalive_interval_sec
        while True:
            await asyncio.sleep(sleep_sec)
            ok, fatal = await self.keepalive_once()
            if fatal:
                return
            sleep_sec = self.keepalive_interval_sec if ok else min(self.keepalive_interval_sec, self.retry_delay_sec)

    def start_keepalive(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._keepalive_loop(), name="uds_listenkey_keepalive")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
            self._task = None


class UserDataStreamParser:
    """Чистый парсер сырых JSON-событий Binance User Data Stream (ACCOUNT_UPDATE и ORDER_TRADE_UPDATE)."""

    @staticmethod
    def _f(val: Any) -> float:
        try:
            return float(val) if val is not None else 0.0
        except (ValueError, TypeError):
            return 0.0

    @classmethod
    def parse_account_update(
        cls,
        payload: Dict[str, Any],
        target_symbols: Optional[Set[str]] = None,
    ) -> List[PositionUpdateEvent]:
        if payload.get("e") != "ACCOUNT_UPDATE":
            return []
        ev_ts = int(payload.get("E", 0) or 0)
        raw_positions = payload.get("a", {}).get("P", [])
        if not isinstance(raw_positions, list):
            return []

        events: List[PositionUpdateEvent] = []
        for p in raw_positions:
            if not isinstance(p, dict):
                continue
            sym = str(p.get("s", "")).upper().strip()
            if not sym or (target_symbols and sym not in target_symbols):
                continue
            ps = str(p.get("ps", "")).upper().strip()
            pa = cls._f(p.get("pa"))
            ep = cls._f(p.get("ep"))
            if ps in ("LONG", "SHORT"):
                events.append(PositionUpdateEvent(sym, ps, pa, ep, ev_ts))  # type: ignore[arg-type]
        return events

    @classmethod
    def parse_order_trade_update(
        cls,
        payload: Dict[str, Any],
        target_symbols: Optional[Set[str]] = None,
    ) -> Optional[OrderTradeUpdateEvent]:
        if payload.get("e") != "ORDER_TRADE_UPDATE":
            return None
        o = payload.get("o")
        if not isinstance(o, dict):
            return None
        sym = str(o.get("s", "")).upper().strip()
        if not sym or (target_symbols and sym not in target_symbols):
            return None
        ps = str(o.get("ps", "")).upper().strip()
        o_side = str(o.get("S", "")).upper().strip()
        if ps not in ("LONG", "SHORT") or o_side not in ("BUY", "SELL"):
            return None
        return OrderTradeUpdateEvent(
            symbol=sym,
            position_side=ps,  # type: ignore[arg-type]
            order_side=o_side,  # type: ignore[arg-type]
            order_id=int(o.get("i", 0) or 0),
            client_order_id=str(o.get("c", "")),
            status=str(o.get("X", "")).upper().strip(),
            order_type=str(o.get("o", "")).upper().strip(),
            price=cls._f(o.get("p")),
            avg_price=cls._f(o.get("ap")),
            orig_qty=cls._f(o.get("q")),
            executed_qty=cls._f(o.get("z")),
            last_filled_qty=cls._f(o.get("l")),
            realized_pnl_usd=cls._f(o.get("rp")),
            commission_amount=cls._f(o.get("n")),
            commission_asset=str(o.get("N", "") or "").upper().strip(),
            event_time_ms=int(payload.get("E", 0) or 0),
        )


class BinanceUserDataStream:
    """
    Поток пользовательских событий Binance Futures (ACCOUNT_UPDATE + ORDER_TRADE_UPDATE):
    - мгновенно триггерит обработку исполненных лимиток сетки и закрытий позиций;
    - на каждом подключении и реконнекте вызывает on_connected() для обязательной REST-сверки.
    """

    def __init__(
        self,
        api_key: str,
        rest_base_url: str,
        ws_base_url: str,
        cfg: UserDataStreamConfig,
        target_symbols: Sequence[str],
        on_position_update: Callable[[PositionUpdateEvent], Awaitable[None]],
        on_order_update: Callable[[OrderTradeUpdateEvent], Awaitable[None]],
        on_connected: Optional[Callable[[], Awaitable[None]]] = None,
    ):
        self.api_key = api_key
        self.rest_base_url = rest_base_url.rstrip("/")
        self.ws_base_url = ws_base_url.rstrip("/")
        self.cfg = cfg
        self.target_symbols: Set[str] = {s.upper().strip() for s in target_symbols if s.strip()}
        self.on_position_update = on_position_update
        self.on_order_update = on_order_update
        self.on_connected = on_connected

        self.logger = UnifiedLogger("BinanceUserDataStream")
        self._stop = asyncio.Event()
        self.is_connected: bool = False
        self.ready: bool = False

    def stop(self) -> None:
        self._stop.set()
        self.ready = False

    async def dispatch_raw_event(self, payload: Dict[str, Any]) -> None:
        """Публичный метод диспетчеризации (удобен для юнит-тестов без сокета)."""
        etype = payload.get("e")
        if etype == "ACCOUNT_UPDATE":
            for pos_ev in UserDataStreamParser.parse_account_update(payload, self.target_symbols):
                await self.on_position_update(pos_ev)
        elif etype == "ORDER_TRADE_UPDATE":
            ord_ev = UserDataStreamParser.parse_order_trade_update(payload, self.target_symbols)
            if ord_ev is not None:
                await self.on_order_update(ord_ev)

    async def run(self) -> None:
        if not self.api_key:
            self.logger.error("Cannot start UserDataStream: API key is empty")
            return
        self._stop.clear()

        while not self._stop.is_set():
            connector = aiohttp.TCPConnector(family=socket.AF_INET, keepalive_timeout=30.0)
            session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=None))
            listen_mgr: Optional[BinanceListenKeyManager] = None
            reconnect_req = asyncio.Event()
            try:
                listen_mgr = BinanceListenKeyManager(
                    api_key=self.api_key,
                    base_url=self.rest_base_url,
                    keepalive_interval_sec=self.cfg.keepalive_interval_sec,
                    session=session,
                    on_invalid_key=reconnect_req.set,
                )
                listen_key = await listen_mgr.create()
                listen_mgr.start_keepalive()

                ws_url = f"{self.ws_base_url}/ws/{listen_key}"
                async with session.ws_connect(
                    ws_url,
                    autoping=True,
                    heartbeat=self.cfg.heartbeat_sec,
                    max_msg_size=0,
                ) as ws:
                    self.is_connected = True
                    self.logger.info("UserDataStream WS connected")
                    if self.on_connected is not None:
                        try:
                            await self.on_connected()
                        except Exception as exc:
                            self.logger.error(f"UserDataStream on_connected REST sync error: {exc}")
                    self.ready = True

                    while not self._stop.is_set() and not ws.closed and not reconnect_req.is_set():
                        try:
                            msg = await ws.receive(timeout=2.0)
                        except asyncio.TimeoutError:
                            continue
                        if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            self.logger.warning(f"UserDataStream socket closed: {msg.type}")
                            break
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        try:
                            data = json.loads(msg.data)
                        except Exception:
                            continue
                        if isinstance(data, dict):
                            if data.get("e") == "listenKeyExpired":
                                self.logger.warning("listenKeyExpired received -> reconnecting UserDataStream")
                                break
                            await self.dispatch_raw_event(data)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.error(f"UserDataStream cycle error: {type(exc).__name__}: {exc}")
            finally:
                self.is_connected = False
                self.ready = False
                if listen_mgr is not None:
                    await listen_mgr.stop()
                with contextlib.suppress(Exception):
                    await session.close()
                if not self._stop.is_set():
                    await asyncio.sleep(self.cfg.reconnect_delay_sec)
