# Path: MarioGridBot/API/BINANCE/ws_price_stream.py
# Role: Автономный WebSocket-стример Binance USD-M Futures (<sym>@trade + официальные закрытые <sym>@kline_<tf>, IPv4, chunking, backoff)

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import socket
import time
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Set, Tuple

import aiohttp

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import WsPriceStreamConfig
from MarioGridBot.CORE.events import PriceTick
from MarioGridBot.CORE.models import Candle


class BinanceHotPriceStream:
    """
    Самостоятельный WebSocket-стример Binance USD-M Futures:
    - комбинированный поток `<sym>@trade` (быстрый тикер для SL/эквити) + `<sym>@kline_<tf>` (точные закрытые OHLCV-свечи);
    - чанкинг по chunk_size потоков, принудительный IPv4, ping, экспоненциальный backoff и on_reconnected-хук.
    """

    def __init__(
        self,
        symbols: Iterable[str],
        ws_base_url: str,
        cfg: WsPriceStreamConfig,
        kline_intervals: Iterable[str] = (),
    ):
        self.logger = UnifiedLogger("BinanceHotPriceStream")
        self.symbols: List[str] = sorted({s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()})
        self.kline_intervals: List[str] = sorted(
            {iv.lower().strip() for iv in kline_intervals if isinstance(iv, str) and iv.strip()}
        )
        self.ws_base_url: str = ws_base_url.rstrip("/")
        self.cfg = cfg

        self._stop = asyncio.Event()
        self.ready = asyncio.Event()
        self._tasks: List[asyncio.Task[None]] = []
        self._bg_tasks: Set[asyncio.Task[None]] = set()
        self._candle_queue: Optional[asyncio.Queue[Optional[Tuple[str, Candle]]]] = None
        self._candle_task: Optional[asyncio.Task[None]] = None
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
        if self._candle_task is not None:
            self._candle_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._candle_task
            self._candle_task = None
        for bt in list(self._bg_tasks):
            bt.cancel()
        for bt in list(self._bg_tasks):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await bt
        self._bg_tasks.clear()
        if self._session is not None and not self._session.closed:
            with contextlib.suppress(Exception):
                await self._session.close()
        self._session = None

    def make_public_url(self, symbols: List[str]) -> str:
        """Комбинированный public-поток тиков (`<sym>@trade`) для Binance USD-M Futures (`/public/stream`)."""
        streams = [f"{s.lower()}@trade" for s in symbols]
        return f"{self.ws_base_url}/public/stream?streams={'/'.join(streams)}"

    def make_market_url(self, symbols: List[str]) -> str:
        """Комбинированный market-поток свечей (`<sym>@kline_<tf>`) для Binance USD-M Futures (`/market/stream`)."""
        streams = [f"{s.lower()}@kline_{iv}" for s in symbols for iv in self.kline_intervals]
        return f"{self.ws_base_url}/market/stream?streams={'/'.join(streams)}"

    def make_url(self, symbols: List[str]) -> str:
        return self.make_public_url(symbols)

    @staticmethod
    def parse_tick(payload: Dict[str, object]) -> Optional[PriceTick]:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return None
        if data.get("e") == "kline":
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

    @staticmethod
    def parse_closed_kline(payload: Dict[str, object]) -> Optional[Tuple[str, Candle]]:
        """Парсит строго закрытую биржевую свечу (`k.x == true`) с реальным OHLC и объёмом."""
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict) or data.get("e") != "kline":
            return None
        k = data.get("k")
        if not isinstance(k, dict) or k.get("x") is not True:
            return None
        sym = str(k.get("s") or data.get("s") or "").upper().strip()
        interval = str(k.get("i", "")).lower().strip()
        if not sym or not interval:
            return None
        try:
            open_ms = int(k["t"])
            close_ms = int(k["T"]) + 1
            o = float(k["o"])
            h = float(k["h"])
            l = float(k["l"])
            c = float(k["c"])
            v = float(k.get("v", 0.0) or 0.0)
        except (KeyError, TypeError, ValueError):
            return None
        if o <= 0.0 or h <= 0.0 or l <= 0.0 or c <= 0.0:
            return None
        return interval, Candle(
            symbol=sym,
            open_ts_ms=open_ms,
            close_ts_ms=close_ms,
            open=o,
            high=h,
            low=l,
            close=c,
            volume=max(0.0, v),
        )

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
        url: str,
        label: str,
        set_ready: bool,
        on_tick: Callable[[PriceTick], Awaitable[None]],
        on_raw_tick: Optional[Callable[[PriceTick], None]],
        on_closed_candle: Optional[Callable[[str, Candle], Awaitable[None]]],
        on_reconnected: Optional[Callable[[], Awaitable[None]]],
    ) -> None:
        backoff = self.cfg.reconnect_min_sec
        connected_once = False

        while not self._stop.is_set():
            try:
                assert self._session is not None
                async with self._session.ws_connect(url, heartbeat=self.cfg.ping_sec, max_msg_size=0) as ws:
                    if set_ready:
                        self.ready.set()
                    backoff = self.cfg.reconnect_min_sec
                    self.logger.info(f"Price WS connected [{label}]")
                    if connected_once and on_reconnected is not None:
                        t_rec = asyncio.create_task(self._run_reconnect_hook(on_reconnected), name="price_ws_catchup")
                        self._bg_tasks.add(t_rec)
                        t_rec.add_done_callback(self._bg_tasks.discard)
                    connected_once = True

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
                            if not isinstance(payload, dict):
                                continue
                            data = payload.get("data")
                            if isinstance(data, dict) and data.get("e") == "kline":
                                if on_closed_candle is not None:
                                    parsed = self.parse_closed_kline(payload)
                                    if parsed is not None:
                                        self._enqueue_closed_candle(parsed, on_closed_candle)
                                continue
                            tick = self.parse_tick(payload)
                            if tick is None:
                                continue
                            if on_raw_tick is not None:
                                on_raw_tick(tick)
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
                    self.logger.warning(f"Price WS [{label}] disconnected ({exc}); reconnect in {backoff:.1f}s")
            if not self._stop.is_set():
                await asyncio.sleep(backoff + random.uniform(0.0, 0.5))
                backoff = min(self.cfg.reconnect_max_sec, backoff * 2.0)

    async def _run_reconnect_hook(self, on_reconnected: Callable[[], Awaitable[None]]) -> None:
        try:
            await on_reconnected()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.logger.warning(f"Price WS on_reconnected catchup error: {exc}")

    def _enqueue_closed_candle(
        self,
        item: Tuple[str, Candle],
        on_closed_candle: Callable[[str, Candle], Awaitable[None]],
    ) -> None:
        """Отправляет закрытую свечу в фоновый воркер, не блокируя приём @trade тиков (SL 0.1s)."""
        if self._candle_queue is None or self._candle_task is None or self._candle_task.done():
            self._candle_queue = asyncio.Queue()
            self._candle_task = asyncio.create_task(
                self._candle_worker(self._candle_queue, on_closed_candle),
                name="price_ws_candles",
            )
        self._candle_queue.put_nowait(item)

    async def _candle_worker(
        self,
        queue: asyncio.Queue[Optional[Tuple[str, Candle]]],
        on_closed_candle: Callable[[str, Candle], Awaitable[None]],
    ) -> None:
        while not self._stop.is_set():
            item = await queue.get()
            if item is None:
                queue.task_done()
                return
            try:
                await on_closed_candle(item[0], item[1])
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.warning(f"Closed candle callback error: {exc}")
            finally:
                queue.task_done()

    async def run(
        self,
        on_tick: Callable[[PriceTick], Awaitable[None]],
        on_closed_candle: Optional[Callable[[str, Candle], Awaitable[None]]] = None,
        on_reconnected: Optional[Callable[[], Awaitable[None]]] = None,
        on_raw_tick: Optional[Callable[[PriceTick], None]] = None,
    ) -> None:
        if not self.symbols:
            self.logger.warning("Price WS started with empty symbols list")
            return
        self._stop.clear()
        connector = aiohttp.TCPConnector(family=socket.AF_INET, keepalive_timeout=30.0)
        self._session = aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=None))
        try:
            if on_closed_candle is not None:
                self._candle_queue = asyncio.Queue()
                self._candle_task = asyncio.create_task(
                    self._candle_worker(self._candle_queue, on_closed_candle),
                    name="price_ws_candles",
                )
            chunk_sz = max(1, int(self.cfg.chunk_size))
            pub_chunks = [
                self.symbols[i : i + chunk_sz]
                for i in range(0, len(self.symbols), chunk_sz)
            ]
            self._tasks = [
                asyncio.create_task(
                    self._run_chunk(
                        self.make_public_url(chunk),
                        f"public/trade {len(chunk)} syms",
                        True,
                        on_tick,
                        on_raw_tick,
                        None,
                        None if (on_closed_candle is not None and self.kline_intervals) else on_reconnected,
                    ),
                    name=f"price_ws_pub_{idx}",
                )
                for idx, chunk in enumerate(pub_chunks)
            ]
            if on_closed_candle is not None and self.kline_intervals:
                syms_per_mkt = max(1, chunk_sz // len(self.kline_intervals))
                mkt_chunks = [
                    self.symbols[i : i + syms_per_mkt]
                    for i in range(0, len(self.symbols), syms_per_mkt)
                ]
                for idx, chunk in enumerate(mkt_chunks):
                    self._tasks.append(
                        asyncio.create_task(
                            self._run_chunk(
                                self.make_market_url(chunk),
                                f"market/kline_{','.join(self.kline_intervals)} {len(chunk)} syms",
                                False,
                                on_tick,
                                None,
                                on_closed_candle,
                                on_reconnected,
                            ),
                            name=f"price_ws_mkt_{idx}",
                        )
                    )
            await asyncio.gather(*self._tasks)
        finally:
            await self.aclose()
