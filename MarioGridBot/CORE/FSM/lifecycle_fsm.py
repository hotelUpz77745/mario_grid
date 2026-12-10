# Path: MarioGridBot/CORE/FSM/lifecycle_fsm.py
# Role: Машина состояний входа, стримовых событий ORDER_TRADE_UPDATE/ACCOUNT_UPDATE и тикового SL-контроля

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

from MarioGridBot.API.BINANCE.income_collector import IncomeCollector
from MarioGridBot.API.BINANCE.user_data_stream import OrderTradeUpdateEvent, PositionUpdateEvent
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import StrategyPassport
from MarioGridBot.CORE.FSM.cycle_finalizer import CycleFinalizer
from MarioGridBot.CORE.FSM.grid_order_executor import GridOrderExecutor
from MarioGridBot.CORE.GRID.grid_builder import BaseGridBuilder, GridBlueprint
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.GRID.zone_ratio_resolver import BaseZoneRatioResolver
from MarioGridBot.CORE.models import (
    Candle,
    ExitReasonType,
    GridLevelState,
    GridPositionState,
    MarkovSignalEvent,
    PositionLifecycleState,
    SideType,
)
from MarioGridBot.CORE.runtime_state_store import RuntimeStateStore
from MarioGridBot.CORE.spec_manager import SpecManager


class PositionLifecycleFSM:
    """
    Центральная машина состояний позиций для одного слота стратегии:
    - идемпотентный вход (дубль по той же стороне скипается, hedge_mode управляет встречной стороной);
    - max_open_grids считает активные стороны (сетки);
    - обработка ORDER_TRADE_UPDATE / ACCOUNT_UPDATE из UserDataStream и виртуального SL в 0.1s лупе;
    - закрытие, ликвидация и финализация делегированы CycleFinalizer (SRP).
    """

    def __init__(
        self,
        passport: StrategyPassport,
        client: Any,
        spec_manager: SpecManager,
        runtime_store: RuntimeStateStore,
        zone_resolver: BaseZoneRatioResolver,
        grid_builder: BaseGridBuilder,
        grid_validator: GridValidator,
        topology_healer: GridTopologyHealer,
        analytics: Any,
        qty_zero_epsilon: float,
        taker_fee_rate: float,
        income_collector: Optional[IncomeCollector] = None,
        on_alert: Optional[Callable[[str], None]] = None,
    ):
        self.passport = passport
        self.client = client
        self.spec_manager = spec_manager
        self.runtime_store = runtime_store
        self.zone_resolver = zone_resolver
        self.grid_builder = grid_builder
        self.grid_validator = grid_validator
        self.healer = topology_healer
        self.executor = GridOrderExecutor(client)
        self.analytics = analytics
        self.qty_zero_epsilon = float(qty_zero_epsilon)
        self.taker_fee_rate = float(taker_fee_rate)
        self.on_alert = on_alert
        self.logger = UnifiedLogger(f"LifecycleFSM[{passport.slot_id}]")

        self.trading_enabled: bool = False
        self.states: Dict[str, Dict[SideType, GridPositionState]] = self.runtime_store.load_slot_states(
            passport.slot_id, passport.symbols
        )
        meta = self.runtime_store.load_slot_meta(passport.slot_id, passport.start_balance_usd)
        self.start_balance_usd: float = float(meta["start_balance_usd"])
        self.realized_balance_usd: float = float(meta["realized_balance_usd"])
        self.last_prices: Dict[str, float] = {}
        self._symbol_locks: Dict[str, asyncio.Lock] = {s: asyncio.Lock() for s in passport.symbols}
        self.finalizer = CycleFinalizer(self, income_collector or IncomeCollector())

    def get_symbol_lock(self, symbol: str) -> asyncio.Lock:
        sym = symbol.upper().strip()
        if sym not in self._symbol_locks:
            self._symbol_locks[sym] = asyncio.Lock()
        return self._symbol_locks[sym]

    def set_trading_enabled(self, enabled: bool) -> None:
        self.trading_enabled = bool(enabled)

    def on_price_tick(self, symbol: str, price: float) -> None:
        if price > 0.0:
            self.last_prices[symbol.upper().strip()] = float(price)

    def count_active_grids(self) -> int:
        """Считает количество активных сеток (сторон: LONG + SHORT по одной монете = 2 сетки)."""
        cnt = 0
        for pair in self.states.values():
            for st in pair.values():
                if st.lifecycle != PositionLifecycleState.IDLE:
                    cnt += 1
        return cnt

    def get_active_states(self) -> List[GridPositionState]:
        out: List[GridPositionState] = []
        for sym in sorted(self.states.keys()):
            for side in ("LONG", "SHORT"):
                st = self.states[sym][side]  # type: ignore[index]
                if st.lifecycle != PositionLifecycleState.IDLE:
                    out.append(st)
        return out

    def calc_unrealized_pnl_usd(self) -> float:
        total = 0.0
        for sym, pair in self.states.items():
            px = self.last_prices.get(sym)
            if px is None or px <= 0.0:
                continue
            for st in pair.values():
                if not st.in_position or st.position_qty <= self.qty_zero_epsilon or st.avg_entry_price is None:
                    continue
                if st.side == "LONG":
                    total += (px - st.avg_entry_price) * st.position_qty
                else:
                    total += (st.avg_entry_price - px) * st.position_qty
        return total

    def get_equity_usd(self) -> float:
        return max(0.0, self.realized_balance_usd + self.calc_unrealized_pnl_usd())

    def persist_symbol(self, symbol: str) -> None:
        sym = symbol.upper().strip()
        now_ms = int(time.time() * 1000)
        for st in self.states[sym].values():
            st.last_updated_ts_ms = now_ms
        self.runtime_store.save_symbol_states(self.passport.slot_id, sym, self.states[sym])
        self.runtime_store.save_slot_meta(self.passport.slot_id, self.start_balance_usd, self.realized_balance_usd)

    def emit_alert(self, html_text: str) -> None:
        if self.on_alert is not None:
            try:
                self.on_alert(html_text)
            except Exception as exc:
                self.logger.warning(f"Alert dispatch error: {exc}")

    async def handle_markov_signal(
        self,
        signal: MarkovSignalEvent,
        recent_candles: Sequence[Candle],
    ) -> bool:
        """Открывает сетку по сигналу Маркова (LONG/SHORT): гейты -> чертёж -> валидация -> MARKET -> лимитки."""
        if not self.trading_enabled:
            return False
        sym = signal.symbol.upper().strip()
        side = signal.side
        if sym not in self.states:
            return False

        async with self.get_symbol_lock(sym):
            state = self.states[sym][side]
            opp_side: SideType = "SHORT" if side == "LONG" else "LONG"
            opp_state = self.states[sym][opp_side]

            if not state.can_accept_entry():
                self.logger.info(f"[{sym}][{side}] SKIP duplicate signal: lifecycle={state.lifecycle.value}")
                return False

            if not self.passport.hedge_mode and opp_state.lifecycle != PositionLifecycleState.IDLE:
                self.logger.info(
                    f"[{sym}][{side}] SKIP opposite signal: hedge_mode=false and {opp_side}={opp_state.lifecycle.value}"
                )
                return False

            if self.count_active_grids() >= self.passport.max_open_grids:
                self.logger.info(f"[{sym}][{side}] SKIP signal: max_open_grids={self.passport.max_open_grids} reached")
                return False

            ref_px = self.last_prices.get(sym, signal.ref_price)
            if ref_px <= 0.0:
                return False

            zr = self.zone_resolver.resolve(side, ref_px, signal, recent_candles)
            bp: Optional[GridBlueprint] = self.grid_builder.build(
                symbol=sym,
                side=side,
                entry_price=ref_px,
                unload_zone_ratio=zr.unload_zone_ratio,
                zone_ratio_mode=zr.mode,
                equity_usd=self.get_equity_usd(),
                confidence_multiplier=signal.confidence_multiplier,
            )
            if bp is None:
                self.logger.warning(f"[{sym}][{side}] GridBuilder returned None @ {ref_px}")
                return False

            val_res = self.grid_validator.validate(bp)
            if not val_res.ok:
                self.logger.warning(f"[{sym}][{side}] Grid validation rejected: {'; '.join(val_res.errors)}")
                return False

            now_ms = int(time.time() * 1000)
            state.lifecycle = PositionLifecycleState.PENDING_ENTRY
            state.pending_entry = True
            state.cycle_id = f"{sym}_{side}_{now_ms}"
            state.opened_ts_ms = now_ms
            self.persist_symbol(sym)

            entry_order_side = "BUY" if side == "LONG" else "SELL"
            res = await self.client.make_order(
                symbol=sym,
                qty=bp.initial_entry_qty,
                side=entry_order_side,
                position_side=side,
                order_type="MARKET",
            )
            if not res.success or not isinstance(res.data, dict):
                self.logger.error(f"[{sym}][{side}] Initial MARKET entry failed: {res.error_msg}")
                state.reset_to_default(now_ts_ms=int(time.time() * 1000))
                self.persist_symbol(sym)
                return False

            fill_qty = float(res.data.get("executedQty") or bp.initial_entry_qty)
            fill_px = float(res.data.get("avgPrice") or ref_px) or ref_px

            final_bp = self.grid_builder.build(
                symbol=sym,
                side=side,
                entry_price=fill_px,
                unload_zone_ratio=zr.unload_zone_ratio,
                zone_ratio_mode=zr.mode,
                equity_usd=self.get_equity_usd(),
                confidence_multiplier=signal.confidence_multiplier,
            )
            active_bp = final_bp if (final_bp is not None and self.grid_validator.validate(final_bp).ok) else bp

            state.lifecycle = PositionLifecycleState.PLACING_GRID
            state.pending_entry = False
            state.in_position = True
            state.entry_price = fill_px
            state.avg_entry_price = fill_px
            state.position_qty = fill_qty
            state.initial_entry_qty = fill_qty
            state.allocated_notional_usd = active_bp.allocated_notional_usd
            state.grid_mode = active_bp.grid_mode
            state.zone_ratio_mode = active_bp.zone_ratio_mode
            state.unload_zone_ratio = active_bp.unload_zone_ratio
            state.lower_price = active_bp.lower_price
            state.upper_price = active_bp.upper_price
            state.stop_loss_price = active_bp.stop_loss_price
            state.anchor_index = active_bp.anchor_index
            state.cur_grid_index = active_bp.anchor_index
            state.single_level_qty = active_bp.single_level_qty
            state.levels = list(active_bp.levels)
            state.accrued_fees_usd += (fill_qty * fill_px) * self.taker_fee_rate
            self.persist_symbol(sym)

            placed = await self.executor.place_initial_grid(state)
            state.lifecycle = PositionLifecycleState.ACTIVE
            self.persist_symbol(sym)

            if self.analytics is not None:
                self.analytics.update_active_grids(self.get_active_states(), self.last_prices, self.get_equity_usd())
                self.analytics.flush()

            self.logger.info(
                f"[{sym}][{side}] GRID OPENED | entry={fill_px:.6g} qty={fill_qty} "
                f"range=[{state.lower_price:.6g}..{state.upper_price:.6g}] SL={state.stop_loss_price:.6g} "
                f"slider={state.cur_grid_index}/{len(state.levels) - 1} placed={placed}"
            )
            self.emit_alert(
                f"🕸 <b>GRID OPEN {sym} {side}</b> (<code>{state.grid_mode}</code> | <code>{state.zone_ratio_mode}</code>)\n"
                f"ТВХ: <code>{fill_px:.6g}</code> | Qty: <code>{fill_qty}</code> | Бюджет: <code>${active_bp.allocated_notional_usd:.2f}</code>\n"
                f"Сетка: <code>{state.lower_price:.6g} .. {state.upper_price:.6g}</code> | SL: <code>{state.stop_loss_price:.6g}</code>\n"
                f"Ползунок: <code>L{state.cur_grid_index}</code> / <code>{len(state.levels) - 1}</code> | Лимиток: <code>{placed}</code>"
            )
            return True

    def _find_level_for_order(self, state: GridPositionState, ev: OrderTradeUpdateEvent) -> Optional[GridLevelState]:
        for lvl in state.levels:
            if lvl.order_id is not None and lvl.order_id == ev.order_id:
                return lvl
        if ev.client_order_id:
            for lvl in state.levels:
                if lvl.client_order_id and lvl.client_order_id == ev.client_order_id:
                    return lvl
        if ev.price > 0.0:
            for lvl in state.levels:
                if self.spec_manager.price_ticks_equal(state.symbol, ev.price, lvl.price, tolerance_ticks=1.0):
                    return lvl
        return None

    async def on_order_trade_update(self, event: OrderTradeUpdateEvent) -> None:
        """Реакция на исполнение лимитки из UserDataStream: сдвиг ползунка и лечение дыры Ping-Pong сетки."""
        sym = event.symbol
        side = event.position_side
        if sym not in self.states:
            return

        async with self.get_symbol_lock(sym):
            state = self.states[sym][side]
            if state.lifecycle != PositionLifecycleState.ACTIVE or not state.has_saved_grid():
                return

            level = self._find_level_for_order(state, event)
            if level is None:
                return

            if event.status in ("CANCELED", "EXPIRED"):
                if level.order_id == event.order_id:
                    level.order_id = None
                    level.status = "CANCELED"
                    self.persist_symbol(sym)
                return

            if event.status != "FILLED":
                return

            if level.status == "FILLED" and level.order_id is None and state.cur_grid_index == level.index:
                return

            exec_qty = event.executed_qty if event.executed_qty > 0.0 else level.order_qty
            fill_px = event.avg_price if event.avg_price > 0.0 else (event.price if event.price > 0.0 else level.price)

            level.status = "FILLED"
            level.order_id = None
            level.filled_qty = exec_qty
            level.avg_fill_price = fill_px
            level.fills_count += 1
            state.cur_grid_index = level.index
            state.grid_fills_count += 1
            state.realized_grid_pnl_usd += event.realized_pnl_usd
            if event.commission_asset in ("USDT", "BUSD", "USDC", ""):
                state.accrued_fees_usd += abs(event.commission_amount)

            is_opening_fill = (side == "LONG" and event.order_side == "BUY") or (
                side == "SHORT" and event.order_side == "SELL"
            )
            if is_opening_fill:
                state.position_qty = self.spec_manager.round_qty(sym, state.position_qty + exec_qty)
            else:
                state.position_qty = max(0.0, state.position_qty - exec_qty)

            self.persist_symbol(sym)
            self.logger.info(
                f"[{sym}][{side}] LIMIT FILLED L{level.index} ({event.order_side}) "
                f"qty={exec_qty} @ {fill_px:.6g} | pos_qty={state.position_qty:.6g}"
            )

            if level.index == state.final_unload_edge_index():
                await self.finalizer.complete_at_unload_edge_locked(state, exit_price=fill_px)
                return

            open_orders = await self.client.fetch_open_orders(sym)
            cur_px = self.last_prices.get(sym, fill_px)
            plan = self.healer.plan_repair(
                state=state,
                open_orders=open_orders,
                current_price=cur_px,
                live_position_qty=state.position_qty,
                filled_level_index=level.index,
            )
            if plan.sl_breached:
                await self.finalizer.liquidate_locked(
                    state, reason="STOP_LOSS", detail=f"SL breached on fill @ {cur_px:.6g}"
                )
                return
            if plan.edge_reached:
                await self.finalizer.complete_at_unload_edge_locked(state, exit_price=cur_px)
                return

            await self.executor.apply_repair_plan(state, plan)
            self.persist_symbol(sym)

    async def on_position_update(self, event: PositionUpdateEvent) -> None:
        """Реакция на ACCOUNT_UPDATE из UserDataStream: синк объёма и детекция внешнего закрытия."""
        sym = event.symbol
        side = event.side
        if sym not in self.states:
            return

        async with self.get_symbol_lock(sym):
            state = self.states[sym][side]
            abs_qty = abs(float(event.position_amt))
            if state.lifecycle in (PositionLifecycleState.IDLE, PositionLifecycleState.PENDING_ENTRY):
                return

            state.position_qty = abs_qty
            if event.entry_price > 0.0:
                state.avg_entry_price = float(event.entry_price)

            if state.lifecycle == PositionLifecycleState.ACTIVE and abs_qty <= self.qty_zero_epsilon:
                reason: ExitReasonType = (
                    "EDGE_TP" if state.cur_grid_index == state.final_unload_edge_index() else "EXTERNAL_CLOSE"
                )
                exit_px = self.last_prices.get(sym, state.avg_entry_price or state.entry_price or 0.0)
                await self.client.cancel_orders_for_side(sym, side)
                await self.finalizer.finalize_cycle_locked(
                    state,
                    exit_price=exit_px,
                    reason=reason,
                    detail="Position became zero on ACCOUNT_UPDATE",
                )
                return

            self.persist_symbol(sym)

    async def check_stop_losses(self) -> int:
        """Тиковая проверка виртуального SL активных сеток (вызывается главной 0.1s лупой)."""
        triggered = 0
        for sym, pair in self.states.items():
            px = self.last_prices.get(sym)
            if px is None or px <= 0.0:
                continue
            for side in ("LONG", "SHORT"):
                st = pair[side]  # type: ignore[index]
                if st.lifecycle != PositionLifecycleState.ACTIVE or st.stop_loss_price is None:
                    continue
                breached = (px <= st.stop_loss_price) if side == "LONG" else (px >= st.stop_loss_price)
                if breached:
                    async with self.get_symbol_lock(sym):
                        if st.lifecycle == PositionLifecycleState.ACTIVE:
                            await self.finalizer.liquidate_locked(
                                st,
                                reason="STOP_LOSS",
                                detail=f"tick={px:.6g} breached SL={st.stop_loss_price:.6g}",
                            )
                            triggered += 1
        return triggered

    async def cleanup_destructive_orphan(self, symbol: str, side: SideType, live_qty: float) -> None:
        sym = symbol.upper().strip()
        async with self.get_symbol_lock(sym):
            await self.finalizer.cleanup_destructive_orphan_locked(self.states[sym][side], live_qty)

    async def finalize_closed_during_downtime(self, symbol: str, side: SideType) -> None:
        sym = symbol.upper().strip()
        async with self.get_symbol_lock(sym):
            state = self.states[sym][side]
            if state.lifecycle == PositionLifecycleState.IDLE:
                return
            await self.client.cancel_orders_for_side(sym, side)
            exit_px = self.last_prices.get(sym, state.avg_entry_price or state.entry_price or 0.0)
            await self.finalizer.finalize_cycle_locked(
                state,
                exit_price=exit_px,
                reason="EXTERNAL_CLOSE",
                detail="Position absent on exchange during reconciliation",
            )
