# Path: MarioGridBot/CORE/FSM/cycle_finalizer.py
# Role: SRP-компонент закрытия, рыночной ликвидации (SL / край / деструкция) и идемпотентной финализации цикла сетки

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Dict, Optional

from MarioGridBot.API.BINANCE.income_collector import IncomeCollector
from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import (
    CycleRecord,
    ExitReasonType,
    GridPositionState,
    PositionLifecycleState,
    SideType,
)

if TYPE_CHECKING:
    from MarioGridBot.CORE.FSM.lifecycle_fsm import PositionLifecycleFSM


class CycleFinalizer:
    """
    Отвечает исключительно за безопасное завершение позиции и цикла сетки (все методы вызываются под per-symbol lock):
    1. Завершение на крайнем разгрузочном уровне (с обязательной MARKET-ликвидацией любого остатка: < 1 или >= 1 уровня).
    2. Аварийная ликвидация по SL (сначала отмена лимиток -> MARKET-закрытие -> контрольная отмена -> финализация).
    3. Лечение деструктивной позиции без сетки (отмена лимиток -> MARKET-ликвидация -> сброс в IDLE).
    4. Идемпотентная запись аналитики (дедупликация по cycle_id) и атомарный сброс рантайма на диск.
    """

    def __init__(self, fsm: "PositionLifecycleFSM", income_collector: IncomeCollector):
        self.fsm = fsm
        self.income_collector = income_collector
        self.logger = UnifiedLogger(f"CycleFinalizer[{fsm.passport.slot_id}]")
        self._finalized_cycle_ids: set[str] = set()

    async def _fetch_live_side_qty(self, symbol: str, side: SideType, fallback_qty: float) -> float:
        positions = await self.fsm.client.fetch_positions(symbol)
        if positions is None:
            return abs(fallback_qty)
        for p in positions:
            if str(p.get("symbol", "")).upper() == symbol and str(p.get("positionSide", "")).upper() == side:
                return abs(float(p.get("positionAmt", 0.0) or 0.0))
        return 0.0

    async def complete_at_unload_edge_locked(self, state: GridPositionState, exit_price: float) -> None:
        sym = state.symbol
        side = state.side
        state.lifecycle = PositionLifecycleState.CLOSING
        state.is_closing = True
        self.fsm.persist_symbol(sym)

        await self.fsm.client.cancel_orders_for_side(sym, side)
        live_qty = await self._fetch_live_side_qty(sym, side, state.position_qty)
        final_exit_px = exit_price

        if live_qty <= self.fsm.qty_zero_epsilon:
            reason: ExitReasonType = "EDGE_TP"
            detail = f"Final unload edge L{state.final_unload_edge_index()} completed cleanly (qty=0)"
        else:
            unit_q = state.single_level_qty or 0.0
            is_dust = unit_q > 0.0 and live_qty < unit_q
            reason = "EDGE_DUST_LIQ" if is_dust else "EDGE_REMAINDER_LIQ"
            detail = (
                f"Edge reached with residual qty={live_qty:.6g} "
                f"({'< 1 level dust' if is_dust else '>= 1 level remainder'}) -> MARKET liquidated"
            )
            close_side = "SELL" if side == "LONG" else "BUY"
            res = await self.fsm.client.make_order(
                symbol=sym,
                qty=live_qty,
                side=close_side,
                position_side=side,
                order_type="MARKET",
            )
            if res.success and isinstance(res.data, dict):
                avg_p = float(res.data.get("avgPrice", 0.0) or 0.0)
                if avg_p > 0.0:
                    final_exit_px = avg_p
            await self.fsm.client.cancel_orders_for_side(sym, side)

        await self.finalize_cycle_locked(state, exit_price=final_exit_px, reason=reason, detail=detail)

    async def liquidate_locked(
        self,
        state: GridPositionState,
        reason: ExitReasonType,
        detail: str,
    ) -> None:
        sym = state.symbol
        side = state.side
        state.lifecycle = PositionLifecycleState.CLOSING
        state.is_closing = True
        self.fsm.persist_symbol(sym)

        # 1. Сначала отменяем все лимитные ордера стороны (исключаем случайный долив во время ликвидации)
        await self.fsm.client.cancel_orders_for_side(sym, side)
        live_qty = await self._fetch_live_side_qty(sym, side, state.position_qty)
        exit_px = self.fsm.last_prices.get(sym, state.avg_entry_price or state.entry_price or 0.0)

        # 2. Рыночная ликвидация всей оставшейся позиции стороны
        if live_qty > self.fsm.qty_zero_epsilon:
            close_side = "SELL" if side == "LONG" else "BUY"
            res = await self.fsm.client.make_order(
                symbol=sym,
                qty=live_qty,
                side=close_side,
                position_side=side,
                order_type="MARKET",
            )
            if res.success and isinstance(res.data, dict):
                avg_p = float(res.data.get("avgPrice", 0.0) or 0.0)
                if avg_p > 0.0:
                    exit_px = avg_p

        # 3. Контрольная зачистка лимиток стороны
        await self.fsm.client.cancel_orders_for_side(sym, side)
        await self.finalize_cycle_locked(state, exit_price=exit_px, reason=reason, detail=detail)

    async def cleanup_destructive_orphan_locked(self, state: GridPositionState, live_qty: float) -> None:
        """Никаких усыновлений: ликвидирует позицию без сохранённой сетки по MARKET и сбрасывает сторону в IDLE."""
        sym = state.symbol
        side = state.side
        self.logger.warning(
            f"[{sym}][{side}] DESTRUCTIVE ORPHAN DETECTED (qty={live_qty}, no saved grid) -> canceling & closing MARKET"
        )
        await self.fsm.client.cancel_orders_for_side(sym, side)
        if abs(live_qty) > self.fsm.qty_zero_epsilon:
            close_side = "SELL" if side == "LONG" else "BUY"
            await self.fsm.client.make_order(
                symbol=sym,
                qty=abs(live_qty),
                side=close_side,
                position_side=side,
                order_type="MARKET",
            )
        await self.fsm.client.cancel_orders_for_side(sym, side)
        state.reset_to_default(now_ts_ms=int(time.time() * 1000))
        self.fsm.persist_symbol(sym)
        self.fsm.emit_alert(
            f"⚠️ <b>DESTRUCTIVE CLEANUP {sym} {side}</b>\n"
            f"На бирже обнаружена поза без сетки (qty=<code>{abs(live_qty)}</code>).\n"
            f"Лимитки отменены, позиция ликвидирована MARKET, стейт сброшен в <code>IDLE</code>."
        )

    async def finalize_cycle_locked(
        self,
        state: GridPositionState,
        exit_price: float,
        reason: ExitReasonType,
        detail: str,
    ) -> None:
        sym = state.symbol
        side = state.side
        state.lifecycle = PositionLifecycleState.FINALIZING
        state.exit_reason = reason
        state.exit_detail = detail

        now_ms = int(time.time() * 1000)
        opened_ms = state.opened_ts_ms if state.opened_ts_ms is not None else now_ms
        cycle_id = state.cycle_id or f"{sym}_{side}_{opened_ms}"
        entry_px = state.entry_price if state.entry_price is not None else exit_price
        alloc_usd = state.allocated_notional_usd if state.allocated_notional_usd is not None else 0.0

        pnl_data: Optional[Dict[str, float]] = None
        try:
            pnl_data = await self.income_collector.collect_cycle_pnl(
                client=self.fsm.client,
                symbol=sym,
                side=side,
                start_time_ms=opened_ms,
                end_time_ms=now_ms + 5000,
            )
        except Exception as exc:
            self.logger.warning(f"[{sym}][{side}] IncomeCollector fallback ({exc})")

        if pnl_data is not None:
            gross_pnl = pnl_data["gross_pnl_usd"]
            fees_usd = pnl_data["fees_usd"]
            funding_usd = pnl_data["funding_usd"]
            net_pnl = pnl_data["net_pnl_usd"]
        else:
            rem_qty = state.position_qty
            avg_px = state.avg_entry_price if state.avg_entry_price is not None else entry_px
            close_gross = (
                ((exit_price - avg_px) * rem_qty) if side == "LONG" else ((avg_px - exit_price) * rem_qty)
            )
            gross_pnl = state.realized_grid_pnl_usd + close_gross
            fees_usd = state.accrued_fees_usd + (exit_price * rem_qty) * self.fsm.taker_fee_rate
            funding_usd = 0.0
            net_pnl = gross_pnl - fees_usd

        record = CycleRecord(
            cycle_id=cycle_id,
            symbol=sym,
            side=side,
            opened_ts_ms=opened_ms,
            closed_ts_ms=now_ms,
            entry_price=entry_px,
            exit_price=exit_price,
            allocated_notional_usd=alloc_usd,
            grid_mode=state.grid_mode or self.fsm.passport.grid.mode,
            zone_ratio_mode=state.zone_ratio_mode or self.fsm.passport.zone_ratio.mode,
            grid_fills_count=state.grid_fills_count,
            gross_pnl_usd=round(gross_pnl, 6),
            fees_usd=round(fees_usd, 6),
            funding_usd=round(funding_usd, 6),
            net_pnl_usd=round(net_pnl, 6),
            exit_reason=reason,
            exit_detail=detail,
        )

        fills_cnt = state.grid_fills_count
        state.reset_to_default(now_ts_ms=now_ms)

        analytics = self.fsm.analytics
        already_recorded = cycle_id in self._finalized_cycle_ids or (
            analytics is not None and hasattr(analytics, "has_cycle") and analytics.has_cycle(cycle_id)
        )
        recorded = False
        if not already_recorded:
            self._finalized_cycle_ids.add(cycle_id)
            self.fsm.realized_balance_usd += net_pnl
            eq_after = self.fsm.get_equity_usd()
            if analytics is not None:
                recorded = bool(analytics.record_completed_cycle(record, current_equity_usd=eq_after))
            else:
                recorded = True
        else:
            eq_after = self.fsm.get_equity_usd()

        self.fsm.persist_symbol(sym)
        if analytics is not None:
            analytics.update_active_grids(self.fsm.get_active_states(), self.fsm.last_prices, eq_after)
            analytics.flush()

        self.logger.info(
            f"[{sym}][{side}] CYCLE CLOSED ({reason}) | fills={fills_cnt} "
            f"net=${net_pnl:+.2f} (gross=${gross_pnl:+.2f}, fees=-${fees_usd:.2f}, fund=${funding_usd:+.2f}) | {detail}"
        )
        if recorded:
            self.fsm.emit_alert(
                f"🏁 <b>GRID CLOSED {sym} {side}</b> (<code>{reason}</code>)\n"
                f"Вход: <code>{entry_px:.6g}</code> → Выход: <code>{exit_price:.6g}</code> | Сработок сетки: <code>{fills_cnt}</code>\n"
                f"Net PnL: <b>${net_pnl:+.2f}</b> | Equity: <code>${eq_after:,.2f}</code>\n"
                f"<i>{detail}</i>"
            )
