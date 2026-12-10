# Path: MarioGridBot/CORE/FSM/cycle_finalizer.py
# Role: Независимый SRP-компонент закрытия, ликвидации (SL/край/деструкция) и сборки CycleRecord (0 ссылок на FSM и HTML)

from __future__ import annotations

import time
from typing import Dict, Optional

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import (
    CycleRecord,
    ExitReasonType,
    GridPositionState,
    OrderSideType,
    SideType,
)
from MarioGridBot.CORE.ports import ExchangeBrokerPort, IncomeCollectorPort


class CycleFinalizer:
    """
    Выполняет биржевые операции закрытия стороны и формирует итоговый CycleRecord:
    - однонаправленная зависимость: зависит только от ExchangeBrokerPort и IncomeCollectorPort;
    - не знает про Telegram/HTML, не хранит ссылку на PositionLifecycleFSM.
    """

    def __init__(
        self,
        slot_id: str,
        broker: ExchangeBrokerPort,
        income_collector: Optional[IncomeCollectorPort],
        qty_zero_epsilon: float,
        taker_fee_rate: float,
        default_grid_mode: str,
        default_zone_mode: str,
    ):
        self.slot_id = str(slot_id)
        self.broker = broker
        self.income_collector = income_collector
        self.qty_zero_epsilon = float(qty_zero_epsilon)
        self.taker_fee_rate = float(taker_fee_rate)
        self.default_grid_mode = str(default_grid_mode)
        self.default_zone_mode = str(default_zone_mode)
        self.logger = UnifiedLogger(f"CycleFinalizer[{self.slot_id}]")

    async def _fetch_live_side_qty(self, symbol: str, side: SideType, fallback_qty: float) -> float:
        positions = await self.broker.fetch_positions(symbol)
        if positions is None:
            return abs(fallback_qty)
        for p in positions:
            if str(p.get("symbol", "")).upper() == symbol and str(p.get("positionSide", "")).upper() == side:
                return abs(float(p.get("positionAmt", 0.0) or 0.0))
        return 0.0

    async def execute_edge_completion(self, state: GridPositionState, exit_price: float) -> CycleRecord:
        """Отменяет лимитки стороны, ликвидирует любой остаток на краю разгрузки по MARKET и собирает CycleRecord."""
        sym = state.symbol
        side = state.side
        await self.broker.cancel_orders_for_side(sym, side)
        live_qty = await self._fetch_live_side_qty(sym, side, state.position_qty)
        final_exit_px = exit_price

        if live_qty <= self.qty_zero_epsilon:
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
            close_side: OrderSideType = "SELL" if side == "LONG" else "BUY"
            res = await self.broker.make_order(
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
            await self.broker.cancel_orders_for_side(sym, side)

        return await self.build_cycle_record(state, exit_price=final_exit_px, reason=reason, detail=detail)

    async def execute_liquidation(
        self,
        state: GridPositionState,
        ref_price: float,
        reason: ExitReasonType,
        detail: str,
    ) -> CycleRecord:
        """Сначала снимает все лимитки стороны, затем ликвидирует позицию MARKET, контрольно чистит лимитки."""
        sym = state.symbol
        side = state.side
        await self.broker.cancel_orders_for_side(sym, side)
        live_qty = await self._fetch_live_side_qty(sym, side, state.position_qty)
        exit_px = ref_price if ref_price > 0.0 else (state.avg_entry_price or state.entry_price or 0.0)

        if live_qty > self.qty_zero_epsilon:
            close_side: OrderSideType = "SELL" if side == "LONG" else "BUY"
            res = await self.broker.make_order(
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

        await self.broker.cancel_orders_for_side(sym, side)
        return await self.build_cycle_record(state, exit_price=exit_px, reason=reason, detail=detail)

    async def execute_destructive_orphan_cleanup(self, symbol: str, side: SideType, live_qty: float) -> float:
        """Никаких усыновлений: снимает лимитки стороны и ликвидирует деструктивный остаток по MARKET."""
        sym = symbol.upper().strip()
        abs_qty = abs(float(live_qty))
        self.logger.warning(
            f"[{sym}][{side}] DESTRUCTIVE ORPHAN DETECTED (qty={abs_qty}, no saved grid) -> canceling & closing MARKET"
        )
        await self.broker.cancel_orders_for_side(sym, side)
        if abs_qty > self.qty_zero_epsilon:
            close_side: OrderSideType = "SELL" if side == "LONG" else "BUY"
            await self.broker.make_order(
                symbol=sym,
                qty=abs_qty,
                side=close_side,
                position_side=side,
                order_type="MARKET",
            )
        await self.broker.cancel_orders_for_side(sym, side)
        return abs_qty

    async def build_cycle_record(
        self,
        state: GridPositionState,
        exit_price: float,
        reason: ExitReasonType,
        detail: str,
    ) -> CycleRecord:
        sym = state.symbol
        side = state.side
        now_ms = int(time.time() * 1000)
        opened_ms = state.opened_ts_ms if state.opened_ts_ms is not None else now_ms
        cycle_id = state.cycle_id or f"{sym}_{side}_{opened_ms}"
        entry_px = state.entry_price if state.entry_price is not None else exit_price
        alloc_usd = state.allocated_notional_usd if state.allocated_notional_usd is not None else 0.0

        pnl_data: Optional[Dict[str, float]] = None
        if self.income_collector is not None:
            try:
                pnl_data = await self.income_collector.collect_cycle_pnl(
                    client=self.broker,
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
            fees_usd = state.accrued_fees_usd + (exit_price * rem_qty) * self.taker_fee_rate
            funding_usd = 0.0
            net_pnl = gross_pnl - fees_usd

        return CycleRecord(
            cycle_id=cycle_id,
            symbol=sym,
            side=side,
            opened_ts_ms=opened_ms,
            closed_ts_ms=now_ms,
            entry_price=entry_px,
            exit_price=exit_price,
            allocated_notional_usd=alloc_usd,
            grid_mode=state.grid_mode or self.default_grid_mode,
            zone_ratio_mode=state.zone_ratio_mode or self.default_zone_mode,
            grid_fills_count=state.grid_fills_count,
            gross_pnl_usd=round(gross_pnl, 6),
            fees_usd=round(fees_usd, 6),
            funding_usd=round(funding_usd, 6),
            net_pnl_usd=round(net_pnl, 6),
            exit_reason=reason,
            exit_detail=detail,
        )
