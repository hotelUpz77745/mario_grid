# Path: MarioGridBot/CORE/watchdog.py
# Role: Доменный сторожевой таймер мониторинга 0.1s игровой лупы, тишины Price WS и планировщик Heartbeat

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from typing import Any, Awaitable, Callable, Optional, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import WatchdogConfig
from MarioGridBot.CORE.events import WatchdogAlertEvent
from MarioGridBot.CORE.ports import DomainEventSink


class MarioGridWatchdog:
    """
    Чистый доменный сторожевой таймер («собачье сердцебиение»):
    1. Контролирует, что _game_loop (0.1s) регулярно обновляет heartbeat;
    2. Контролирует поток котировок Price WS (отсутствие тишины);
    3. Генерирует доменные WatchdogAlertEvent (зависание / тишина / восстановление) без TG/HTML-зависимостей;
    4. Раз в heartbeat_interval_sec дёргает внедрённый async-коллбек тихого Telegram Heartbeat.
    """

    def __init__(
        self,
        cfg: WatchdogConfig,
        on_event: Optional[DomainEventSink] = None,
        on_heartbeat: Optional[Callable[[], Awaitable[None]]] = None,
        now_fn: Optional[Callable[[], float]] = None,
        is_backtest: Optional[bool] = None,
    ):
        self.cfg = cfg
        self.on_event = on_event
        self.on_heartbeat = on_heartbeat
        self._now_fn = now_fn or time.monotonic
        self.is_backtest = (os.getenv("MARIOGRID_BACKTEST") == "1") if is_backtest is None else bool(is_backtest)
        self.logger = UnifiedLogger("MarioGridWatchdog")

        now = float(self._now_fn())
        self._last_loop_beat: float = now
        self._last_ws_tick: float = now
        self._last_heartbeat_ts: Optional[float] = None
        self._loop_alert_sent: bool = False
        self._ws_alert_sent: bool = False
        self._running: bool = False
        self._task: Optional[asyncio.Task[Any]] = None

    def beat_game_loop(self) -> None:
        """Фиксирует живой такт главной 0.1s лупы."""
        self._last_loop_beat = float(self._now_fn())

    def record_price_tick(self) -> None:
        """Фиксирует получение тика/свечи от Price WS."""
        self._last_ws_tick = float(self._now_fn())

    @property
    def loop_age_sec(self) -> float:
        return max(0.0, float(self._now_fn()) - self._last_loop_beat)

    @property
    def ws_silence_sec(self) -> float:
        return max(0.0, float(self._now_fn()) - self._last_ws_tick)

    @staticmethod
    def snapshot_metrics(watchdog: Optional["MarioGridWatchdog"]) -> Tuple[bool, Optional[float], Optional[float]]:
        if watchdog is None or not watchdog.cfg.enabled:
            return False, None, None
        return True, watchdog.loop_age_sec, watchdog.ws_silence_sec

    def _emit(self, alert_kind: str, age_sec: float, threshold_sec: float) -> None:
        if self.on_event is None:
            return
        try:
            self.on_event(
                WatchdogAlertEvent(
                    alert_kind=alert_kind,
                    age_sec=float(age_sec),
                    threshold_sec=float(threshold_sec),
                )
            )
        except Exception as exc:
            self.logger.warning(f"Watchdog event dispatch failed ({alert_kind}): {exc}")

    async def check_once(self) -> None:
        """Одна детерминированная итерация проверки здоровья лупы, WS и триггера Heartbeat."""
        if not self.cfg.enabled or self.is_backtest:
            return

        now = float(self._now_fn())

        # 1. Контроль зависания 0.1s игровой лупы
        loop_age = max(0.0, now - self._last_loop_beat)
        if loop_age >= self.cfg.loop_timeout_sec:
            if not self._loop_alert_sent:
                self._loop_alert_sent = True
                self.logger.warning(
                    f"Game loop freeze detected: age={loop_age:.1f}s >= {self.cfg.loop_timeout_sec:.1f}s"
                )
                self._emit("LOOP_FROZEN", loop_age, self.cfg.loop_timeout_sec)
        elif self._loop_alert_sent:
            self._loop_alert_sent = False
            self.logger.info(f"Game loop recovered (age={loop_age:.1f}s)")
            self._emit("LOOP_RECOVERED", loop_age, self.cfg.loop_timeout_sec)

        # 2. Контроль тишины потока котировок Price WS
        ws_age = max(0.0, now - self._last_ws_tick)
        if ws_age >= self.cfg.ws_silence_timeout_sec:
            if not self._ws_alert_sent:
                self._ws_alert_sent = True
                self.logger.warning(
                    f"Price WS silence detected: age={ws_age:.1f}s >= {self.cfg.ws_silence_timeout_sec:.1f}s"
                )
                self._emit("WS_SILENT", ws_age, self.cfg.ws_silence_timeout_sec)
        elif self._ws_alert_sent:
            self._ws_alert_sent = False
            self.logger.info(f"Price WS recovered (age={ws_age:.1f}s)")
            self._emit("WS_RECOVERED", ws_age, self.cfg.ws_silence_timeout_sec)

        # 3. Тихий периодический Telegram Heartbeat
        if self.on_heartbeat is not None and (
            self._last_heartbeat_ts is None or (now - self._last_heartbeat_ts) >= self.cfg.heartbeat_interval_sec
        ):
            self._last_heartbeat_ts = now
            try:
                await self.on_heartbeat()
            except Exception as exc:
                self.logger.warning(f"Heartbeat callback failed: {exc}")

    async def start(self) -> None:
        if not self.cfg.enabled or self.is_backtest:
            self.logger.info("MarioGridWatchdog disabled (config or backtest mode)")
            return
        if self._running:
            return
        now = float(self._now_fn())
        self._last_loop_beat = now
        self._last_ws_tick = now
        self._last_heartbeat_ts = None
        self._loop_alert_sent = False
        self._ws_alert_sent = False
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="mg_watchdog")
        self.logger.info(
            f"MarioGridWatchdog started | loop_to={self.cfg.loop_timeout_sec:.0f}s | "
            f"ws_to={self.cfg.ws_silence_timeout_sec:.0f}s | hb={self.cfg.heartbeat_interval_sec:.0f}s"
        )

    async def _loop(self) -> None:
        while self._running:
            try:
                await self.check_once()
            except Exception as exc:
                self.logger.error(f"Watchdog loop error: {exc}")
            await asyncio.sleep(self.cfg.check_interval_sec)

    async def stop(self) -> None:
        self._running = False
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
        self._task = None
