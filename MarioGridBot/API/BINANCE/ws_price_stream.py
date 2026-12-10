# Path: MarioGridBot/API/BINANCE/ws_price_stream.py
# Role: Автономный WebSocket-стример живых цен Binance USD-M Futures (<sym>@trade, IPv4, chunking, ping, backoff)

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import socket
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, Iterable, List, Optional

import aiohttp

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import WsPriceStreamConfig


@dataclass(frozen=True, slots=True)
class PriceTick:
    """Единый тик живой рыночной цены Binance Futures."""

    symbol: str
    price: float
    event_time_ms: int


class BinanceHotPriceStream:
    """
    Самостоятельный WebSocket-стример живых цен Binance USD-M Futures:
    - комбинированный поток <ws_base>/stream?streams=<sym>@trade/...;
    - чанкинг по chunk_size символов, принудительный IPv4, ping и экспоненциальный backoff.
    """

    def __init__(
        self,
        symbols: Iterable[str],
        ws_base_url: str,
        cfg: WsPriceStreamConfig,
    ):
        self.logger = UnifiedLogger("BinanceHotPriceStream")
        self.symbols: List[str] = sorted({s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()})
        self.ws_base_url: str = ws_base_url.rstrip("/")
        self.cfg = cfg

        self._stop = asyncio.Event()
        self.ready = asyncio.Event()
        self._tasks: List[asyncio.Task[None]] = []
        self._session: Optional[aiohttp.ClientSession] = None
        self._last_emit_ms: Dict[str, int] = {}

    def stop(self) -> None:
        self._stop.set()

    async def aclose(self) -> None:
        self._stop.set()
        for t in list(self._tasks):
            t.cancel()
        for t in list(self._tasks):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        self._tasks.clear()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None

    def make_url(self, symbols: List[str]) -> str:
        streams = "/".join(f"{s.lower()}@trade" for s in symbols)
        return f"{self.ws_base_url}/stream?streams={streams}"

    @staticmethod
    def parse_tick(payload: Dict[str, object]) -> Optional[PriceTick]:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return None
        sym = str(data.get("s", "")).upper().strip()
        if not sym:
            return None
        try:
            px = float(data.get("p", 0.0) or 0.0)
        except (TypeError, ValueError):
            return None
        if px <= 0.0:
            return None
        try:
            ts = int(data.get("E", int(time.time() * 1000)) or int(time.time() * 1000))
        except (TypeError, ValueError):
            ts = int(time.time() * 1000)
        return PriceTick(symbol=sym, price=px, event_time_ms=ts)

    def _should_emit(self, sym: str, now_ms: int) -> bool:
        th = self.cfg.throttle_ms
        if th is None or th <= 0:
            return True
        last = self._last_emit_ms.get(sym, 0)
        if (now_ms - last) >= th:
            self._last_emit_ms[sym] = now_ms
            return True
        return False

    async def _ping_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not self._stop.is_set() and not ws.closed:
            await asyncio.sleep(self.cfg.ping_sec)
            if ws.closed:
                break
            try:
                await ws.ping()
            except Exception:
                break

    async def _run_chunk(
        self,
        chunk_syms: List[str],
        on_tick: Callable[[PriceTick], Awaitable[None]],
    ) -> None:
        url = self.make_url(chunk_syms)
        backoff = self.cfg.reconnect_min_sec

        while not self._stop.is_set():
            try:
                assert self._session is not None
                async with self._session.ws_connect(url, heartbeat=self.cfg.ping_sec, max_msg_size=0) as ws:
                    self.ready.set()
                    backoff = self.cfg.reconnect_min_sec
                    self.logger.info(f"Price WS connected ({len(chunk_syms)} symbols)")
                    ping_task = asyncio.create_task(self._ping_loop(ws))
                    try:
                        async for msg in ws:
                            if self._stop.is_set():
                                break
                            if msg.type != aiohttp.WSMsgType.TEXT:
                                if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                    break
                                continue
                            try:
                                payload = json.loads(msg.data)
                            except Exception:
                                continue
                            tick = self.parse_tick(payload)
                            if tick is None:
                                continue
                            if self._should_emit(tick.symbol, tick.event_time_ms):
                                await on_tick(tick)
                    finally:
                        ping_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await ping_task
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._stop.is_set():
                    self.logger.warning(f"Price WS disconnected ({exc}); reconnect in {backoff:.1f}s")
            if not self._stop.is_set():
                await asyncio.sleep(backoff + random.uniform(0.0, 0.5))
                backoff = min(self.cfg.reconnect_max_sec, backoff * 2.0)

    async def run(self, on_tick: Callable[[PriceTick], Awaitable[None]]) -> None:
        if not self.symbols:
            self.logger.warning("Price WS started with empty symbols list")
            return
        self._stop.clear()
        connector = aiohttp.TCPConnector(family=socket.AF_INET, keepalive_timeout=30.0)
        self._session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=None))
        try:
            chunks = [
                self.symbols[i : i + self.cfg.chunk_size]
                for i in range(0, len(self.symbols), self.cfg.chunk_size)
            ]
            self._tasks = [
                asyncio.create_task(self._run_chunk(chunk, on_tick), name=f"price_ws_{idx}")
                for idx, chunk in enumerate(chunks)
            ]
            await asyncio.gather(*self._tasks)
        finally:
            await self.aclose()
