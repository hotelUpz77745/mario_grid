# Path: MarioGridPaper/tick_router.py
# Role: Неблокирующий маршрутизатор живых тиков (@trade) и очереди пересечений ордеров для MarioGridPaperRuntime

from __future__ import annotations

import asyncio
from typing import Any, Dict, Optional, Sequence

from MarioGridBot.CORE.events import PriceTick
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.watchdog import MarioGridWatchdog


class PaperTickRouter:
    """
    Разделяет горячий WS reader и асинхронную обработку ордеров:
    - sync on_raw_tick проверяет все 100% тиков до троттлинга на касание лимиток/SL и ставит пересечённые тики в FIFO-очередь;
    - async worker дренирует пересечения в точном порядке без потери проколов и затем обрабатывает свежие idle-цены;
    - прямой вызов async on_price_tick без запущенного воркера работает синхронно для совместимости с юнит-тестами.
    """

    def __init__(self, slots: Sequence[Any], watchdog: Optional[MarioGridWatchdog] = None) -> None:
        self.slots = slots
        self.watchdog = watchdog
        self._crossed_queue: asyncio.Queue[PriceTick] = asyncio.Queue()
        self._latest_idle_ticks: Dict[str, PriceTick] = {}
        self._wakeup: asyncio.Event = asyncio.Event()
        self.worker_running: bool = False

    @staticmethod
    def has_crossed_sl(fsm: PositionLifecycleFSM, symbol: str, price: float) -> bool:
        for st in fsm.states.get(symbol, {}).values():
            if st.in_position and st.stop_loss_price is not None and st.stop_loss_price > 0.0:
                if (st.side == "LONG" and price <= st.stop_loss_price) or (
                    st.side == "SHORT" and price >= st.stop_loss_price
                ):
                    return True
        return False

    def on_raw_tick(self, tick: PriceTick) -> None:
        if self.watchdog is not None:
            self.watchdog.record_price_tick()
        sym, px, crossed = tick.symbol, tick.price, False
        for slot in self.slots:
            if sym not in slot.passport.symbols:
                continue
            slot.fsm.on_price_tick(sym, px)
            if slot.broker.has_crossed_order(sym, px) or self.has_crossed_sl(slot.fsm, sym, px):
                crossed = True
        if crossed and self.worker_running:
            self._crossed_queue.put_nowait(tick)
            self._wakeup.set()

    async def process_tick_async(self, tick: PriceTick) -> None:
        sym = tick.symbol
        for slot in self.slots:
            if sym not in slot.passport.symbols:
                continue
            slot.fsm.on_price_tick(sym, tick.price)
            await slot.broker.on_price_tick(sym, tick.price, tick.event_time_ms)
            if self.has_crossed_sl(slot.fsm, sym, tick.price):
                await slot.fsm.check_stop_losses()

    async def on_throttled_tick(self, tick: PriceTick) -> None:
        if self.worker_running:
            self._latest_idle_ticks[tick.symbol] = tick
            self._wakeup.set()
            return
        self.on_raw_tick(tick)
        await self.process_tick_async(tick)

    async def run_worker(self, is_running_fn: Any) -> None:
        self.worker_running = True
        try:
            while is_running_fn():
                self._wakeup.clear()
                while not self._crossed_queue.empty():
                    await self.process_tick_async(self._crossed_queue.get_nowait())
                if self._latest_idle_ticks:
                    batch = list(self._latest_idle_ticks.values())
                    self._latest_idle_ticks.clear()
                    for idle_t in batch:
                        await self.process_tick_async(idle_t)
                if is_running_fn() and self._crossed_queue.empty() and not self._latest_idle_ticks:
                    await self._wakeup.wait()
        finally:
            self.worker_running = False

    def notify(self) -> None:
        self._wakeup.set()
