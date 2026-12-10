# Path: MarioGridBot/CORE/FSM/reconciler.py
# Role: Реконсилятор старта и фонового REST-аудита (лечение дыр Ping-Pong сетки, проверка ползунка, чистка деструктивных поз)

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM
from MarioGridBot.CORE.models import PositionLifecycleState, SideType


class ExchangeReconciler:
    """
    Сверяет локальный рантайм на диске с живым состоянием Binance Futures (позиции + открытые лимитные ордера):
    1. Запускается при старте, при каждом реконнекте UserDataStream и периодически по rest_failsafe_sec.
    2. Работает строго по пулу монет слота (passport.symbols).
    3. Если поза на бирже есть, но сетки в рантайме нет -> деструктивное состояние -> ликвидация MARKET и сброс в IDLE.
    4. Если поза и сохранённая сетка есть -> перепроверка ползунка cur_grid_index + лечение пустот/дублей через GridTopologyHealer.
    5. Если сетка числится ACTIVE, но на бирже позиции уже нет -> отмена остаточных лимиток, аналитика, сброс в IDLE.
    """

    def __init__(self, fsm: PositionLifecycleFSM):
        self.fsm = fsm
        self.logger = UnifiedLogger(f"Reconciler[{fsm.passport.slot_id}]")
        self._reconcile_lock = asyncio.Lock()

    async def reconcile_all(self) -> Dict[str, int]:
        stats = {
            "checked_sides": 0,
            "healed_orders_placed": 0,
            "healed_orders_canceled": 0,
            "orphans_cleaned": 0,
            "closed_finalized": 0,
            "sl_triggered": 0,
            "edge_completed": 0,
        }

        async with self._reconcile_lock:
            positions = await self.fsm.client.fetch_positions()
            if positions is None:
                self.logger.warning("Reconcile skipped: fetch_positions returned None")
                return stats
            open_orders = await self.fsm.client.fetch_open_orders()

            pos_map: Dict[Tuple[str, str], Tuple[float, float]] = {}
            for p in positions:
                sym = str(p.get("symbol", "")).upper().strip()
                ps = str(p.get("positionSide", "")).upper().strip()
                if ps in ("LONG", "SHORT"):
                    amt = abs(float(p.get("positionAmt", 0.0) or 0.0))
                    ep = float(p.get("entryPrice", 0.0) or 0.0)
                    pos_map[(sym, ps)] = (amt, ep)

            orders_by_sym_side: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
            for o in open_orders:
                sym = str(o.get("symbol", "")).upper().strip()
                ps = str(o.get("positionSide", "")).upper().strip()
                if ps in ("LONG", "SHORT"):
                    orders_by_sym_side.setdefault((sym, ps), []).append(o)

            eps = self.fsm.qty_zero_epsilon
            for sym in self.fsm.passport.symbols:
                for side in ("LONG", "SHORT"):
                    stats["checked_sides"] += 1
                    live_qty, live_ep = pos_map.get((sym, side), (0.0, 0.0))
                    side_orders = orders_by_sym_side.get((sym, side), [])
                    await self._reconcile_one_side(sym, side, live_qty, live_ep, side_orders, eps, stats)  # type: ignore[arg-type]

        return stats

    async def _reconcile_one_side(
        self,
        symbol: str,
        side: SideType,
        live_qty: float,
        live_entry: float,
        side_orders: List[Dict[str, Any]],
        eps: float,
        stats: Dict[str, int],
    ) -> None:
        state = self.fsm.states[symbol][side]

        # Случай 1: в рантайме IDLE (или застрявший PENDING_ENTRY без сетки)
        if state.lifecycle in (PositionLifecycleState.IDLE, PositionLifecycleState.PENDING_ENTRY):
            if live_qty > eps:
                # Деструкция: есть позиция без сетки -> никаких усыновлений, чистим и закрываем MARKET
                await self.fsm.cleanup_destructive_orphan(symbol, side, live_qty)
                stats["orphans_cleaned"] += 1
                return
            if side_orders:
                ids = [int(o["orderId"]) for o in side_orders]
                await self.fsm.client.cancel_limit_orders(symbol, ids)
                stats["healed_orders_canceled"] += len(ids)
            if state.lifecycle == PositionLifecycleState.PENDING_ENTRY:
                async with self.fsm.get_symbol_lock(symbol):
                    state.reset_to_default()
                    self.fsm.persist_symbol(symbol)
            return

        # Случай 2: сетка числилась ACTIVE/PLACING_GRID, но позиции на бирже уже нет
        if live_qty <= eps:
            await self.fsm.finalize_closed_during_downtime(symbol, side)
            stats["closed_finalized"] += 1
            return

        # Случай 3: позиция на бирже жива, но сохранённая сетка повреждена
        if not state.has_saved_grid():
            await self.fsm.cleanup_destructive_orphan(symbol, side, live_qty)
            stats["orphans_cleaned"] += 1
            return

        # Случай 4: штатная ресторация / лечение дыр Ping-Pong сетки строго по сохранённым ценам
        async with self.fsm.get_symbol_lock(symbol):
            if state.lifecycle not in (PositionLifecycleState.ACTIVE, PositionLifecycleState.PLACING_GRID):
                return
            state.lifecycle = PositionLifecycleState.ACTIVE
            state.in_position = True
            state.position_qty = live_qty
            if live_entry > 0.0:
                state.avg_entry_price = live_entry

            cur_px = self.fsm.last_prices.get(symbol, live_entry or state.entry_price or 0.0)
            plan = self.fsm.healer.plan_repair(
                state=state,
                open_orders=side_orders,
                current_price=cur_px,
                live_position_qty=live_qty,
                filled_level_index=None,
            )

            if plan.sl_breached:
                await self.fsm.finalizer.liquidate_locked(
                    state,
                    reason="STOP_LOSS",
                    detail=f"SL breached during reconcile @ {cur_px:.6g}",
                )
                stats["sl_triggered"] += 1
                return

            if plan.edge_reached:
                await self.fsm.finalizer.complete_at_unload_edge_locked(state, exit_price=cur_px)
                stats["edge_completed"] += 1
                return

            slider_changed = plan.new_cur_grid_index != state.cur_grid_index
            if plan.orders_to_cancel or plan.orders_to_place or slider_changed:
                self.logger.info(
                    f"[{symbol}][{side}] Healing grid: slider {state.cur_grid_index}->{plan.new_cur_grid_index}, "
                    f"cancel={len(plan.orders_to_cancel)}, place={len(plan.orders_to_place)}"
                )
            res = await self.fsm.executor.apply_repair_plan(state, plan)
            stats["healed_orders_canceled"] += res["canceled"]
            stats["healed_orders_placed"] += res["placed"]
            self.fsm.persist_symbol(symbol)
