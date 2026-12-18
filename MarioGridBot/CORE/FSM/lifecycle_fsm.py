# Path: MarioGridBot/CORE/FSM/lifecycle_fsm.py
# Role: Чистая машина состояний жизненного цикла позиции (0 импортов API/TG/STORAGE, только CORE/ports и доменные события)

from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.config_loader import OrderPlacementConfig, StrategyPassport
from MarioGridBot.CORE.events import (
    DomainEvent, GridClosedEvent, GridOpenedEvent, OrderTradeUpdateEvent, OrphanCleanedEvent, PositionUpdateEvent,
)
from MarioGridBot.CORE.FSM.cycle_finalizer import CycleFinalizer
from MarioGridBot.CORE.FSM.fsm_audit_logger import (
    apply_full_fill_and_log, find_level_for_order, log_external_cancel, log_grid_opened,
    log_repair_applied, record_and_log_partial_fill,
)
from MarioGridBot.CORE.FSM.grid_order_executor import GridOrderExecutor
from MarioGridBot.CORE.GRID.grid_builder import AtrRangeGridBuilder, GridBlueprint
from MarioGridBot.CORE.GRID.grid_rebuilder import GridRangeRebuilder
from MarioGridBot.CORE.GRID.grid_validator import GridValidator
from MarioGridBot.CORE.GRID.topology_healer import GridTopologyHealer
from MarioGridBot.CORE.MARKOV.market_sentinel import MarketSentinel
from MarioGridBot.CORE.MARKOV.portfolio_risk_guard import PortfolioRiskGuard
from MarioGridBot.CORE.models import (
    Candle, CycleRecord, ExitReasonType, GridLevelState, GridPositionState,
    MarkovSignalEvent, OrderSideType, PositionLifecycleState, SideType,
)
from MarioGridBot.CORE.ports import (
    AnalyticsPort, DomainEventSink, ExchangeBrokerPort, IncomeCollectorPort, RuntimeStateStorePort,
)
from MarioGridBot.CORE.spec_manager import SpecManager


class PositionLifecycleFSM:
    """
    Чистая доменная машина состояний для одного слота (строго 3-слойная изоляция):
    - зависит исключительно от портов из CORE/ports.py (0 прямых импортов API/STORAGE/TG);
    - не формирует HTML — эмитит типизированные доменные события через DomainEventSink;
    - обеспечивает идемпотентность входов, hedge_mode, max_open_grids по сторонам и лечение Ping-Pong сетки.
    """

    def __init__(
        self,
        passport: StrategyPassport,
        broker: ExchangeBrokerPort,
        spec_manager: SpecManager,
        runtime_store: RuntimeStateStorePort,
        grid_builder: AtrRangeGridBuilder,
        grid_validator: GridValidator,
        topology_healer: GridTopologyHealer,
        analytics: Optional[AnalyticsPort],
        qty_zero_epsilon: float,
        taker_fee_rate: float,
        income_collector: Optional[IncomeCollectorPort] = None,
        on_event: Optional[DomainEventSink] = None,
        liquidation_retry_delay_sec: float = 0.35,
        clock_ms: Optional[Callable[[], int]] = None,
        market_sentinel: Optional[MarketSentinel] = None,
        portfolio_risk_guard: Optional[PortfolioRiskGuard] = None,
        grid_rebuilder: Optional[GridRangeRebuilder] = None,
        order_placement_cfg: Optional[OrderPlacementConfig] = None,
    ):
        self.passport = passport
        self.broker = broker
        self.spec_manager = spec_manager
        self.runtime_store = runtime_store
        self.grid_builder = grid_builder
        self.grid_validator = grid_validator
        self.healer = topology_healer
        self.rebuilder = grid_rebuilder or GridRangeRebuilder(passport.grid, spec_manager, grid_validator.min_notional_safety_ratio, qty_zero_epsilon)
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.executor = GridOrderExecutor(
            broker, clock_ms=self._clock_ms, placement_cfg=order_placement_cfg,
            max_active_limit_orders_per_side=passport.grid.max_active_limit_orders_per_side,
            rebuy_on_unload_fill=passport.grid.rebuy_on_unload_fill,
        )
        self.analytics = analytics
        self.qty_zero_epsilon = float(qty_zero_epsilon)
        self.taker_fee_rate = float(taker_fee_rate)
        self.on_event = on_event
        self.market_sentinel = market_sentinel
        self.portfolio_risk_guard = portfolio_risk_guard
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
        self._finalized_cycle_ids: set[str] = set()
        self._last_pos_event_ms: Dict[tuple[str, SideType], int] = {}
        self.finalizer = CycleFinalizer(passport.slot_id, broker, income_collector, qty_zero_epsilon, taker_fee_rate, passport.grid.mode, passport.grid.atr_cap_mode, spec_manager, liquidation_retry_delay_sec=liquidation_retry_delay_sec, clock_ms=self._clock_ms)

    def _lock(self, symbol: str) -> asyncio.Lock:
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
        return sum(1 for p in self.states.values() for st in p.values() if st.lifecycle != PositionLifecycleState.IDLE)

    def get_active_states(self) -> List[GridPositionState]:
        return [
            self.states[sym][side]  # type: ignore[index]
            for sym in sorted(self.states.keys())
            for side in ("LONG", "SHORT")
            if self.states[sym][side].lifecycle != PositionLifecycleState.IDLE  # type: ignore[index]
        ]

    def calc_open_realized_net_pnl_usd(self) -> float:
        """Суммарный реализованный нетто-PnL пинг-понга по всем открытым активным сеткам."""
        return sum(st.realized_grid_net_pnl_usd() for st in self.get_active_states())

    def calc_unrealized_pnl_usd(self) -> float:
        return sum(
            st.unrealized_pnl_usd(self.last_prices.get(sym))
            for sym, p in self.states.items() for st in p.values()
        )

    def calc_open_funding_usd(self) -> float:
        """Суммарный накопленный 8h funding по открытым активным сеткам."""
        return sum(float(st.accrued_funding_usd or 0.0) for st in self.get_active_states())

    def get_equity_usd(self) -> float:
        entry_fees = sum(float(st.entry_fee_usd or 0.0) for st in self.get_active_states())
        open_fund = self.calc_open_funding_usd()
        return max(0.0, self.realized_balance_usd + self.calc_open_realized_net_pnl_usd() + self.calc_unrealized_pnl_usd() - entry_fees + open_fund)

    async def update_open_funding_usd(self, symbol: str, side: SideType, funding_usd: float) -> bool:
        """Синхронизирует накопленный фандинг открытой стороны (PAPER/PROD) под per-symbol lock."""
        sym = symbol.upper().strip()
        if sym not in self.states or side not in self.states[sym]:
            return False
        val = round(float(funding_usd), 6)
        async with self._lock(sym):
            st = self.states[sym][side]
            if st.lifecycle == PositionLifecycleState.IDLE or abs(float(st.accrued_funding_usd) - val) <= 1e-6:
                return False
            st.accrued_funding_usd = val
            self._persist(sym)
            return True

    def _persist(self, symbol: str) -> None:
        sym = symbol.upper().strip()
        now_ms = self._clock_ms()
        for st in self.states[sym].values():
            st.last_updated_ts_ms = now_ms
        self.runtime_store.save_symbol_states(self.passport.slot_id, sym, self.states[sym])
        self.runtime_store.save_slot_meta(self.passport.slot_id, self.start_balance_usd, self.realized_balance_usd)

    def _emit_event(self, event: DomainEvent) -> None:
        if self.on_event is not None:
            try:
                self.on_event(event)
            except Exception as exc:
                self.logger.warning(f"Domain event sink error: {exc}")

    def _commit_finalized_record_locked(self, state: GridPositionState, record: CycleRecord) -> None:
        """Атомарный сброс состояния, идемпотентный учёт баланса/аналитики и эмиссия GridClosedEvent."""
        sym = state.symbol
        state.lifecycle = PositionLifecycleState.FINALIZING
        state.reset_to_default(now_ts_ms=record.closed_ts_ms)
        already = record.cycle_id in self._finalized_cycle_ids or (
            self.analytics is not None and self.analytics.has_cycle(record.cycle_id)
        )
        recorded = False
        if not already:
            self._finalized_cycle_ids.add(record.cycle_id)
            self.realized_balance_usd += record.net_pnl_usd
            eq_after = self.get_equity_usd()
            recorded = bool(self.analytics.record_completed_cycle(record, current_equity_usd=eq_after)) if self.analytics else True
        else:
            eq_after = self.get_equity_usd()
        self._persist(sym)
        if self.analytics is not None:
            self.analytics.update_active_grids(self.get_active_states(), self.last_prices, eq_after)
            self.analytics.flush()
        self.logger.info(
            f"[{sym}][{record.side}] CYCLE CLOSED ({record.exit_reason}) | peels={record.peels_count}/{record.grid_fills_count} "
            f"net=${record.net_pnl_usd:+.2f} | {record.exit_detail}"
        )
        if recorded:
            self._emit_event(GridClosedEvent(slot_id=self.passport.slot_id, record=record, equity_after_usd=eq_after))

    def _finalize_or_keep_active_locked(self, state: GridPositionState, rec: Optional[CycleRecord]) -> bool:
        """Финализирует цикл при подтверждённом закрытии; при провале ликвидации сохраняет ACTIVE для повтора."""
        if rec is None:
            state.lifecycle = PositionLifecycleState.ACTIVE
            state.is_closing = False
            self._persist(state.symbol)
            return False
        self._commit_finalized_record_locked(state, rec)
        return True

    async def _close_side_locked(
        self,
        state: GridPositionState,
        ref_px: float,
        reason: ExitReasonType,
        detail: str,
        is_edge: bool = False,
    ) -> bool:
        state.lifecycle = PositionLifecycleState.CLOSING
        state.is_closing = True
        self._persist(state.symbol)
        rec = (
            await self.finalizer.execute_edge_completion(state, exit_price=ref_px)
            if is_edge
            else await self.finalizer.execute_liquidation(state, ref_px, reason, detail)
        )
        return self._finalize_or_keep_active_locked(state, rec)

    async def _cleanup_orphan_locked(self, state: GridPositionState, live_qty: float) -> bool:
        cleaned_ok, liq_q = await self.finalizer.execute_destructive_orphan_cleanup(state.symbol, state.side, live_qty)
        if cleaned_ok:
            state.reset_to_default(now_ts_ms=self._clock_ms())
            self._persist(state.symbol)
            self._emit_event(OrphanCleanedEvent(self.passport.slot_id, state.symbol, state.side, liq_q))
        return cleaned_ok

    def _sync_qty_from_positions_or_delta(
        self,
        state: GridPositionState,
        is_open_fill: bool,
        exec_qty: float,
        event_time_ms: int,
        positions: Optional[List[Dict[str, Any]]],
    ) -> None:
        """Авторитетно синхронизирует position_qty без двойного учёта при гонке ACCOUNT_UPDATE и ORDER_TRADE_UPDATE."""
        sym, side = state.symbol, state.side
        if positions is not None:
            live_qty = 0.0
            for p in positions:
                if str(p.get("symbol", "")).upper() == sym and str(p.get("positionSide", "")).upper() == side:
                    live_qty = abs(float(p.get("positionAmt", 0.0) or 0.0))
                    ep = float(p.get("entryPrice", 0.0) or 0.0)
                    if ep > 0.0:
                        state.avg_entry_price = ep
                    break
            state.position_qty = live_qty
            return

        last_pos_ms = self._last_pos_event_ms.get((sym, side), 0)
        if last_pos_ms > 0 and abs(int(event_time_ms) - last_pos_ms) <= 2000:
            return
        state.position_qty = (
            self.spec_manager.round_qty(sym, state.position_qty + exec_qty)
            if is_open_fill
            else max(0.0, state.position_qty - exec_qty)
        )

    async def handle_markov_signal(self, signal: MarkovSignalEvent, recent_candles: Sequence[Candle] = ()) -> bool:
        _ = recent_candles
        if not self.trading_enabled:
            self.logger.info(f"[{signal.symbol}][{signal.side}] SKIP signal: trading PAUSED")
            return False
        sym = signal.symbol.upper().strip()
        side = signal.side
        if sym not in self.states:
            return False

        async with self._lock(sym):
            state = self.states[sym][side]
            opp_side: SideType = "SHORT" if side == "LONG" else "LONG"
            opp_state = self.states[sym][opp_side]

            if not state.can_accept_entry():
                self.logger.info(f"[{sym}][{side}] SKIP duplicate signal: lifecycle={state.lifecycle.value}")
                return False
            if not self.passport.hedge_mode and opp_state.lifecycle != PositionLifecycleState.IDLE:
                self.logger.info(f"[{sym}][{side}] SKIP opposite signal: hedge_mode=false")
                return False
            if self.count_active_grids() >= self.passport.max_open_grids:
                self.logger.info(f"[{sym}][{side}] SKIP signal: max_open_grids={self.passport.max_open_grids}")
                return False

            ref_px = self.last_prices.get(sym, signal.ref_price)
            if ref_px <= 0.0:
                self.logger.info(f"[{sym}][{side}] SKIP signal: ref_px<=0")
                return False

            # Полный входной контур Mario: confidence * vol * MarketSentinel(BTC) * PortfolioRiskGuard
            eff_mult = signal.effective_size_multiplier
            if self.market_sentinel is not None:
                s_dec = self.market_sentinel.evaluate(side)
                if not s_dec.allowed:
                    self.logger.info(f"[{sym}][{side}] SKIP by MarketSentinel (btc={s_dec.btc_regime})")
                    return False
                eff_mult *= s_dec.size_multiplier

            cur_eq = self.get_equity_usd()
            if self.portfolio_risk_guard is not None:
                r_dec = self.portfolio_risk_guard.evaluate(sym, side, cur_eq, self.get_active_states())
                if not r_dec.allowed:
                    self.logger.info(f"[{sym}][{side}] SKIP by PortfolioRiskGuard ({r_dec.block_reason})")
                    return False
                eff_mult *= r_dec.size_multiplier

            bp: Optional[GridBlueprint] = self.grid_builder.build(
                sym, side, ref_px, signal.entry_atr, cur_eq, eff_mult
            )
            if bp is None:
                self.logger.warning(
                    f"[{sym}][{side}] SKIP signal: blueprint build returned None (px={ref_px:.6g}, atr={signal.entry_atr})"
                )
                return False
            val_res = self.grid_validator.validate(bp)
            if not val_res.ok:
                self.logger.warning(f"[{sym}][{side}] Grid validation rejected: {'; '.join(val_res.errors)}")
                return False

            now_ms = self._clock_ms()
            state.lifecycle = PositionLifecycleState.PENDING_ENTRY
            state.pending_entry = True
            state.cycle_id = f"{sym}_{side}_{now_ms}"
            state.opened_ts_ms = now_ms
            self._persist(sym)

            entry_order_side: OrderSideType = "BUY" if side == "LONG" else "SELL"
            res = await self.broker.make_order(sym, bp.initial_entry_qty, entry_order_side, side, order_type="MARKET")
            if not res.success or not isinstance(res.data, dict):
                self.logger.error(f"[{sym}][{side}] Initial MARKET entry failed: {res.error_msg}")
                state.reset_to_default(now_ts_ms=self._clock_ms())
                self._persist(sym)
                return False

            fill_qty = float(res.data.get("executedQty") or bp.initial_entry_qty)
            fill_px = float(res.data.get("avgPrice") or ref_px) or ref_px
            final_bp = self.grid_builder.build(sym, side, fill_px, signal.entry_atr, self.get_equity_usd(), eff_mult)
            active_bp = final_bp if (final_bp is not None and self.grid_validator.validate(final_bp).ok) else bp

            state.apply_opened_grid(
                fill_px=fill_px, fill_qty=fill_qty, allocated_notional_usd=active_bp.allocated_notional_usd,
                grid_mode=active_bp.grid_mode, atr_cap_mode=active_bp.atr_cap_mode, entry_atr=active_bp.entry_atr,
                initial_sl_risk_usd=active_bp.initial_sl_risk_usd, lower_price=active_bp.lower_price,
                upper_price=active_bp.upper_price, stop_loss_price=active_bp.stop_loss_price,
                anchor_index=active_bp.anchor_index, single_level_qty=active_bp.single_level_qty,
                levels=active_bp.levels, entry_fee_usd=(fill_qty * fill_px) * self.taker_fee_rate, opened_ts_ms=now_ms,
                interval_qtys=active_bp.interval_qtys,
            )
            self._persist(sym)

            placed = await self.executor.place_initial_grid(state)
            state.lifecycle = PositionLifecycleState.ACTIVE
            self._persist(sym)
            if self.analytics is not None:
                self.analytics.update_active_grids(self.get_active_states(), self.last_prices, self.get_equity_usd())
                self.analytics.flush()
            log_grid_opened(self.logger, state, active_bp, placed)
            self._emit_event(GridOpenedEvent(self.passport.slot_id, sym, side, active_bp.grid_mode, active_bp.atr_cap_mode, fill_px, fill_qty, active_bp.allocated_notional_usd, active_bp.lower_price, active_bp.upper_price, active_bp.stop_loss_price, active_bp.anchor_index, len(state.levels), placed))
            return True

    async def maybe_rebuild_grids(
        self, symbol: str, current_atr: Optional[float], current_price: float, now_ts_ms: int
    ) -> int:
        """Плановый пересчёт ATR-диапазона активных сеток (раз в rebuild_interval_days): отмена и пересоздание лимиток."""
        sym = symbol.upper().strip()
        if sym not in self.states or current_atr is None or current_atr <= 0.0 or current_price <= 0.0:
            return 0
        actions = 0
        async with self._lock(sym):
            for side in ("LONG", "SHORT"):
                state = self.states[sym][side]  # type: ignore[index]
                plan = self.rebuilder.plan_rebuild(state, current_price, current_atr, now_ts_ms)
                if plan.action == "SKIP":
                    continue
                if plan.action in ("CLOSE_SL", "CLOSE_TP"):
                    reason: ExitReasonType = "STOP_LOSS" if plan.action == "CLOSE_SL" else "EDGE_TP"
                    if await self._close_side_locked(state, current_price, reason, plan.reason):
                        actions += 1
                    continue
                await self.broker.cancel_orders_for_side(sym, side)
                state.apply_rebuilt_grid(
                    lower_price=plan.lower_price, upper_price=plan.upper_price, stop_loss_price=plan.stop_loss_price,
                    anchor_index=plan.anchor_index, cur_grid_index=plan.cur_grid_index,
                    single_level_qty=plan.single_level_qty, levels=plan.levels,
                    current_atr=current_atr, rebuild_ts_ms=now_ts_ms, interval_qtys=plan.interval_qtys,
                )
                self._persist(sym)
                placed = await self.executor.place_initial_grid(state)
                self._persist(sym)
                actions += 1
                self.logger.info(f"[{sym}][{side}] ATR REBUILD #{state.rebuilds_count}: {plan.reason} | placed={placed}")
        return actions

    def _find_level(self, state: GridPositionState, ev: OrderTradeUpdateEvent) -> Optional[GridLevelState]:
        return find_level_for_order(self.spec_manager, state, ev)

    async def on_order_trade_update(self, event: OrderTradeUpdateEvent) -> None:
        sym, side = event.symbol, event.position_side
        if sym not in self.states:
            return
        async with self._lock(sym):
            state = self.states[sym][side]
            if state.lifecycle not in (PositionLifecycleState.ACTIVE, PositionLifecycleState.PLACING_GRID) or not state.has_saved_grid():
                return
            level = find_level_for_order(self.spec_manager, state, event)
            if level is None:
                return
            if event.status in ("CANCELED", "EXPIRED"):
                if level.order_id == event.order_id:
                    level.order_id, level.status = None, "CANCELED"
                    self._persist(sym)
                    paused = (state.lifecycle != PositionLifecycleState.ACTIVE) or (not self.trading_enabled)
                    log_external_cancel(self.logger, state, level, event, paused=paused)
                    if not paused:
                        fb_px = state.avg_entry_price or state.entry_price or 0.0
                        await self._sync_and_heal_locked(state, False, 0.0, event.event_time_ms, fb_px, None, "CANCEL_HEAL")
                return
            if event.status == "PARTIALLY_FILLED":
                record_and_log_partial_fill(self.logger, state, level, event)
                self._persist(sym)
                return
            if event.status != "FILLED" or (
                level.status == "FILLED" and level.order_id is None and state.cur_grid_index == level.index
            ):
                return

            is_open_fill, exec_qty, fill_px = apply_full_fill_and_log(self.logger, state, level, event)
            if level.index == state.final_unload_edge_index():
                await self._close_side_locked(state, fill_px, "EDGE_TP", "", is_edge=True)
                return
            await self._sync_and_heal_locked(
                state, is_open_fill, exec_qty, event.event_time_ms, fill_px, level.index, "PING-PONG"
            )

    async def _sync_and_heal_locked(
        self, state: GridPositionState, is_open_fill: bool, exec_qty: float,
        ev_ms: int, fallback_px: float, filled_idx: Optional[int], source: str,
    ) -> None:
        sym = state.symbol
        open_orders = await self.broker.fetch_open_orders(sym)
        positions = await self.broker.fetch_positions(sym)
        if positions is not None or exec_qty > 0.0:
            self._sync_qty_from_positions_or_delta(state, is_open_fill, exec_qty, ev_ms, positions)
        self._persist(sym)
        if open_orders is None:
            self.logger.warning(f"[{sym}][{state.side}] fetch_open_orders failed ({source}) -> repair deferred")
            return
        cur_px = self.last_prices.get(sym, fallback_px)
        res = await self._apply_repair_or_close_locked(
            state, open_orders, cur_px, filled_idx, source, f"SL breached @ {cur_px:.6g}"
        )
        if isinstance(res, dict) and self.analytics is not None:
            self.analytics.update_active_grids(self.get_active_states(), self.last_prices, self.get_equity_usd())

    async def on_position_update(self, event: PositionUpdateEvent) -> None:
        sym, side = event.symbol, event.side
        if sym not in self.states:
            return
        async with self._lock(sym):
            self._last_pos_event_ms[(sym, side)] = int(event.event_time_ms)
            state = self.states[sym][side]
            if state.lifecycle in (PositionLifecycleState.IDLE, PositionLifecycleState.PENDING_ENTRY):
                return
            abs_qty = abs(float(event.position_amt))
            state.position_qty = abs_qty
            if event.entry_price > 0.0:
                state.avg_entry_price = float(event.entry_price)
            if state.lifecycle == PositionLifecycleState.ACTIVE and abs_qty <= self.qty_zero_epsilon:
                edge_idx = state.final_unload_edge_index()
                reason: ExitReasonType = "EXTERNAL_CLOSE"
                detail = "Position zero on ACCOUNT_UPDATE"
                if edge_idx is not None and state.cur_grid_index == edge_idx:
                    reason = "EDGE_TP"
                    detail = f"Final unload edge L{edge_idx} completed (ACCOUNT_UPDATE)"
                elif edge_idx is not None:
                    edge_lvl = state.levels[edge_idx]
                    open_orders = await self.broker.fetch_open_orders(sym)
                    edge_order_gone = (
                        open_orders is not None
                        and edge_lvl.order_id is not None
                        and all(int(o.get("orderId", -1)) != edge_lvl.order_id for o in open_orders)
                    )
                    if edge_order_gone:
                        reason = "EDGE_TP"
                        state.record_level_fill(
                            edge_lvl,
                            float(edge_lvl.filled_qty or edge_lvl.order_qty),
                            float(edge_lvl.avg_fill_price or edge_lvl.price),
                            is_unload=True,
                        )
                        detail = f"Final unload edge L{edge_idx} completed (ACCOUNT_UPDATE arrived first)"

                await self._finalize_external_close_locked(state, reason, detail)
                return
            self._persist(sym)

    async def _finalize_external_close_locked(
        self, state: GridPositionState, reason: ExitReasonType, detail: str
    ) -> None:
        exit_px = self.last_prices.get(state.symbol, state.avg_entry_price or state.entry_price or 0.0)
        await self.broker.cancel_orders_for_side(state.symbol, state.side)
        rec = await self.finalizer.build_cycle_record(state, exit_px, reason, detail)
        self._commit_finalized_record_locked(state, rec)

    async def check_stop_losses(self) -> int:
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
                    async with self._lock(sym):
                        if st.lifecycle == PositionLifecycleState.ACTIVE:
                            if await self._close_side_locked(
                                st, px, "STOP_LOSS", f"tick={px:.6g} breached SL={st.stop_loss_price:.6g}"
                            ):
                                triggered += 1
        return triggered

    async def reconcile_side_from_exchange(
        self,
        symbol: str,
        side: SideType,
        live_qty: float,
        live_entry: float,
        side_orders: Sequence[Dict[str, Any]],
    ) -> Dict[str, int]:
        """Единый публичный вход реконсиляции одной стороны под per-symbol lock (вызывается из ExchangeReconciler)."""
        res = {"healed_placed": 0, "healed_canceled": 0, "orphans_cleaned": 0, "closed_finalized": 0, "sl": 0, "edge": 0}
        sym = symbol.upper().strip()
        eps = self.qty_zero_epsilon

        async with self._lock(sym):
            state = self.states[sym][side]

            if state.lifecycle in (PositionLifecycleState.IDLE, PositionLifecycleState.PENDING_ENTRY):
                if live_qty > eps:
                    res["orphans_cleaned"] = int(await self._cleanup_orphan_locked(state, live_qty))
                    return res
                if side_orders:
                    ids = [int(o["orderId"]) for o in side_orders]
                    await self.broker.cancel_limit_orders(sym, ids)
                    res["healed_canceled"] = len(ids)
                if state.lifecycle == PositionLifecycleState.PENDING_ENTRY:
                    state.reset_to_default(now_ts_ms=self._clock_ms())
                    self._persist(sym)
                return res
            if live_qty <= eps:
                await self._finalize_external_close_locked(state, "EXTERNAL_CLOSE", "Closed during downtime")
                res["closed_finalized"] = 1
                return res
            if not state.has_saved_grid():
                res["orphans_cleaned"] = int(await self._cleanup_orphan_locked(state, live_qty))
                return res
            state.lifecycle, state.in_position, state.position_qty = PositionLifecycleState.ACTIVE, True, live_qty
            if live_entry > 0.0:
                state.avg_entry_price = live_entry
            cur_px = self.last_prices.get(sym, live_entry or state.entry_price or 0.0)
            applied = await self._apply_repair_or_close_locked(
                state, side_orders, cur_px, None, "RECONCILE", f"SL on reconcile @ {cur_px:.6g}"
            )
            if applied in ("SL", "EDGE"):
                res[applied.lower()] = 1
            elif isinstance(applied, dict):
                res["healed_canceled"], res["healed_placed"] = applied["canceled"], applied["placed"]
            return res

    async def _apply_repair_or_close_locked(
        self, state: GridPositionState, open_orders: Sequence[Dict[str, Any]],
        cur_px: float, filled_idx: Optional[int], source: str, sl_detail: str,
    ) -> Any:
        plan = self.healer.plan_repair(state, open_orders, cur_px, state.position_qty, filled_level_index=filled_idx)
        if plan.sl_breached:
            return "SL" if await self._close_side_locked(state, cur_px, "STOP_LOSS", sl_detail) else "CLOSE_FAILED"
        if plan.edge_reached:
            return "EDGE" if await self._close_side_locked(state, cur_px, "EDGE_TP", "", is_edge=True) else "CLOSE_FAILED"
        applied = await self.executor.apply_repair_plan(state, plan)
        self._persist(state.symbol)
        log_repair_applied(self.logger, state, plan, applied, source=source)
        return applied
