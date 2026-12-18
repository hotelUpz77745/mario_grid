# Path: MarioGridBot/CORE/FSM/cycle_finalizer.py
# Role: Независимый SRP-компонент закрытия, retry-ликвидации (SL/край/деструкция) и сборки CycleRecord (0 ссылок на FSM и HTML)

from __future__ import annotations

import asyncio
import time
from typing import Callable, Dict, Optional, Tuple

from MarioGridBot.c_log import UnifiedLogger
from MarioGridBot.CORE.models import (
    CycleRecord,
    ExitReasonType,
    GridPositionState,
    OrderSideType,
    SideType,
)
from MarioGridBot.CORE.ports import ExchangeBrokerPort, IncomeCollectorPort
from MarioGridBot.CORE.spec_manager import SpecManager


class CycleFinalizer:
    """
    Выполняет биржевые операции закрытия стороны с retry-защитой и формирует итоговый CycleRecord:
    - однонаправленная зависимость: зависит только от ExchangeBrokerPort, SpecManager и IncomeCollectorPort;
    - при провале MARKET-ликвидации возвращает None, не позволяя FSM сбросить незакрытую позицию в IDLE.
    """

    def __init__(
        self,
        slot_id: str,
        broker: ExchangeBrokerPort,
        income_collector: Optional[IncomeCollectorPort],
        qty_zero_epsilon: float,
        taker_fee_rate: float,
        default_grid_mode: str,
        default_atr_cap_mode: str,
        spec_manager: Optional[SpecManager] = None,
        liquidation_max_attempts: int = 3,
        liquidation_retry_delay_sec: float = 0.35,
        clock_ms: Optional[Callable[[], int]] = None,
    ):
        self.slot_id = str(slot_id)
        self.broker = broker
        self.income_collector = income_collector
        self.spec_manager = spec_manager
        self.qty_zero_epsilon = float(qty_zero_epsilon)
        self.taker_fee_rate = float(taker_fee_rate)
        self.default_grid_mode = str(default_grid_mode)
        self.default_atr_cap_mode = str(default_atr_cap_mode)
        self.liquidation_max_attempts = max(1, int(liquidation_max_attempts))
        self.liquidation_retry_delay_sec = max(0.0, float(liquidation_retry_delay_sec))
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.logger = UnifiedLogger(f"CycleFinalizer[{self.slot_id}]")

    def _round_qty(self, symbol: str, qty: float) -> float:
        q = abs(float(qty))
        if self.spec_manager is not None:
            return self.spec_manager.round_qty(symbol, q)
        return q

    async def _fetch_live_side_qty(self, symbol: str, side: SideType, fallback_qty: float) -> float:
        positions = await self.broker.fetch_positions(symbol)
        if positions is None:
            return abs(fallback_qty)
        for p in positions:
            if str(p.get("symbol", "")).upper() == symbol and str(p.get("positionSide", "")).upper() == side:
                return abs(float(p.get("positionAmt", 0.0) or 0.0))
        return 0.0

    async def _liquidate_side_with_retry(
        self,
        symbol: str,
        side: SideType,
        fallback_qty: float,
        default_exit_px: float,
    ) -> Tuple[bool, float, float]:
        """Пытается закрыть позицию по MARKET до liquidation_max_attempts раз. Возвращает (closed_ok, exit_px, rem_qty)."""
        sym = symbol.upper().strip()
        close_side: OrderSideType = "SELL" if side == "LONG" else "BUY"
        exit_px = float(default_exit_px)
        rem_hint = abs(float(fallback_qty))

        for attempt in range(1, self.liquidation_max_attempts + 1):
            live_qty = await self._fetch_live_side_qty(sym, side, rem_hint)
            if live_qty <= self.qty_zero_epsilon:
                return True, exit_px, 0.0

            order_qty = self._round_qty(sym, live_qty)
            if order_qty <= self.qty_zero_epsilon:
                return True, exit_px, 0.0

            res = await self.broker.make_order(
                symbol=sym,
                qty=order_qty,
                side=close_side,
                position_side=side,
                order_type="MARKET",
            )
            if res.success and isinstance(res.data, dict):
                avg_p = float(res.data.get("avgPrice", 0.0) or 0.0)
                if avg_p > 0.0:
                    exit_px = avg_p
                exec_q = float(res.data.get("executedQty", 0.0) or 0.0)
                rem_hint = max(0.0, live_qty - exec_q)
                if rem_hint <= self.qty_zero_epsilon:
                    return True, exit_px, 0.0
                self.logger.warning(
                    f"[{sym}][{side}] Partial MARKET close attempt {attempt}/{self.liquidation_max_attempts}: "
                    f"exec={exec_q} rem={rem_hint}"
                )
            else:
                self.logger.warning(
                    f"[{sym}][{side}] MARKET liquidation attempt {attempt}/{self.liquidation_max_attempts} "
                    f"failed: {res.error_msg}"
                )
                rem_hint = await self._fetch_live_side_qty(sym, side, live_qty)
                if rem_hint <= self.qty_zero_epsilon:
                    return True, exit_px, 0.0

            if attempt < self.liquidation_max_attempts and self.liquidation_retry_delay_sec > 0.0:
                await asyncio.sleep(self.liquidation_retry_delay_sec * attempt)

        final_rem = await self._fetch_live_side_qty(sym, side, rem_hint)
        if final_rem <= self.qty_zero_epsilon:
            return True, exit_px, 0.0

        self.logger.error(
            f"[{sym}][{side}] CRITICAL: MARKET liquidation failed after {self.liquidation_max_attempts} attempts "
            f"(remaining qty={final_rem:.6g}) -> keeping state ACTIVE for immediate retry"
        )
        return False, exit_px, final_rem

    async def execute_edge_completion(self, state: GridPositionState, exit_price: float) -> Optional[CycleRecord]:
        """Отменяет лимитки стороны, гарантированно ликвидирует остаток на краю разгрузки и собирает CycleRecord."""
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
            closed_ok, final_exit_px, rem_qty = await self._liquidate_side_with_retry(
                sym, side, live_qty, exit_price
            )
            await self.broker.cancel_orders_for_side(sym, side)
            if not closed_ok:
                state.position_qty = rem_qty
                return None
            detail = (
                f"Edge reached with residual qty={live_qty:.6g} "
                f"({'< 1 level dust' if is_dust else '>= 1 level remainder'}) -> MARKET liquidated"
            )

        return await self.build_cycle_record(state, exit_price=final_exit_px, reason=reason, detail=detail)

    async def execute_liquidation(
        self,
        state: GridPositionState,
        ref_price: float,
        reason: ExitReasonType,
        detail: str,
    ) -> Optional[CycleRecord]:
        """Снимает лимитки стороны, гарантированно ликвидирует позицию MARKET с retry; при провале возвращает None."""
        sym = state.symbol
        side = state.side
        await self.broker.cancel_orders_for_side(sym, side)
        default_px = ref_price if ref_price > 0.0 else (state.avg_entry_price or state.entry_price or 0.0)
        closed_ok, exit_px, rem_qty = await self._liquidate_side_with_retry(
            sym, side, state.position_qty, default_px
        )
        await self.broker.cancel_orders_for_side(sym, side)
        if not closed_ok:
            state.position_qty = rem_qty
            return None
        return await self.build_cycle_record(state, exit_price=exit_px, reason=reason, detail=detail)

    async def execute_destructive_orphan_cleanup(
        self, symbol: str, side: SideType, live_qty: float
    ) -> Tuple[bool, float]:
        """Никаких усыновлений: снимает лимитки стороны и ликвидирует деструктивный остаток по MARKET с retry."""
        sym = symbol.upper().strip()
        abs_qty = abs(float(live_qty))
        self.logger.warning(
            f"[{sym}][{side}] DESTRUCTIVE ORPHAN DETECTED (qty={abs_qty}, no saved grid) -> canceling & closing MARKET"
        )
        await self.broker.cancel_orders_for_side(sym, side)
        closed_ok = True
        if abs_qty > self.qty_zero_epsilon:
            closed_ok, _, _ = await self._liquidate_side_with_retry(sym, side, abs_qty, 0.0)
        await self.broker.cancel_orders_for_side(sym, side)
        return closed_ok, abs_qty

    async def build_cycle_record(
        self,
        state: GridPositionState,
        exit_price: float,
        reason: ExitReasonType,
        detail: str,
    ) -> CycleRecord:
        sym = state.symbol
        side = state.side
        now_ms = self._clock_ms()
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
            fees_usd = state.entry_fee_usd + state.accrued_fees_usd + (exit_price * rem_qty) * self.taker_fee_rate
            funding_usd = float(state.accrued_funding_usd or 0.0)
            net_pnl = gross_pnl - fees_usd + funding_usd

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
            atr_cap_mode=state.atr_cap_mode or self.default_atr_cap_mode,
            grid_fills_count=state.grid_fills_count,
            gross_pnl_usd=round(gross_pnl, 6),
            fees_usd=round(fees_usd, 6),
            funding_usd=round(funding_usd, 6),
            net_pnl_usd=round(net_pnl, 6),
            exit_reason=reason,
            exit_detail=detail,
            initial_entry_qty=float(state.initial_entry_qty or 0.0),
            initial_sl_risk_usd=float(state.initial_sl_risk_usd or 0.0),
            rebuilds_count=int(state.rebuilds_count),
            peels_count=int(state.peels_count),
            peel_realized_net_usd=round(float(state.peel_realized_net_usd), 6),
            peel_move_pct_sum=round(float(state.peel_move_pct_sum), 6),
        )
