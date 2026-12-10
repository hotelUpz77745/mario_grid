# Path: MarioGridBot/CORE/GRID/grid_rebuilder.py
# Role: Периодический пересчёт ATR-диапазона активной сетки (раз в N дней) с режимами якоря current_price и entry_price и жёстким риск-лимитом

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Literal, Optional, Tuple

from MarioGridBot.CORE.config_loader import GridConfig
from MarioGridBot.CORE.GRID.grid_builder import (
    build_atr_price_ladder,
    compute_atr_span_ratios,
    compute_interval_counts,
)
from MarioGridBot.CORE.models import GridLevelState, GridPositionState, PositionLifecycleState
from MarioGridBot.CORE.spec_manager import SpecManager

MS_PER_DAY = 86_400_000
RebuildActionType = Literal["SKIP", "REBUILD", "CLOSE_TP", "CLOSE_SL"]


@dataclass(frozen=True, slots=True)
class RebuildPlan:
    """Детерминированный план плановой перестройки активной ATR-сетки."""

    action: RebuildActionType
    reason: str
    lower_price: float = 0.0
    upper_price: float = 0.0
    stop_loss_price: float = 0.0
    anchor_index: int = 0
    cur_grid_index: int = 0
    single_level_qty: float = 0.0
    levels: List[GridLevelState] = field(default_factory=list)


class GridRangeRebuilder:
    """
    Чистый доменный перестройщик диапазона активной сетки по свежему ATR (SRP, 0 IO):
    - срабатывает строго раз в `rebuild_interval_days` (по умолчанию 3 суток);
    - поддерживает два режима якоря:
      1) `current_price`: строит новый коридор от текущей цены с храповиком SL (`sl_ratchet_only`);
      2) `entry_price`: пересчитывает границы вокруг исходного входа, фиксируя ползунок у текущей цены;
    - распределяет строго фактический остаток `position_qty` в зону разгрузки и ограничивает новые
      закупочные уровни исходным бюджетом/риском (`allocated_notional_usd` / `initial_sl_risk_usd` + люфт `<= 2%`).
    """

    def __init__(
        self,
        grid_cfg: GridConfig,
        spec_manager: SpecManager,
        min_notional_safety_ratio: float = 0.05,
        qty_zero_epsilon: float = 1e-8,
    ):
        self.grid_cfg = grid_cfg
        self.spec_manager = spec_manager
        self.min_notional_safety_ratio = float(min_notional_safety_ratio)
        self.qty_zero_epsilon = float(qty_zero_epsilon)

    def is_due(self, state: GridPositionState, now_ts_ms: int) -> bool:
        if self.grid_cfg.rebuild_interval_days is None:
            return False
        if state.lifecycle != PositionLifecycleState.ACTIVE or not state.in_position:
            return False
        ref_ts = state.last_rebuild_ts_ms if state.last_rebuild_ts_ms is not None else state.opened_ts_ms
        if ref_ts is None:
            return False
        return (int(now_ts_ms) - int(ref_ts)) >= (self.grid_cfg.rebuild_interval_days * MS_PER_DAY)

    def _fit_unload_qty(
        self, sym: str, pos_qty: float, unload_prices: List[float], max_n_unload: int
    ) -> Optional[Tuple[int, float]]:
        """Подбирает число уровней разгрузки (от max_n_unload вниз до 1), чтобы unit_qty проходил minNotional и minQty."""
        spec = self.spec_manager.get_spec(sym)
        req_notional = (spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)) if spec else 0.0
        min_qty = spec.min_qty if spec else self.qty_zero_epsilon
        min_px = min(unload_prices) if unload_prices else 0.0
        if min_px <= 0.0:
            return None

        for n_u in range(max(1, max_n_unload), 0, -1):
            uq = self.spec_manager.round_qty(sym, pos_qty / float(n_u))
            if uq >= min_qty and (uq * min_px) >= req_notional:
                return n_u, uq
        return None

    def _build_levels_with_risk_cap(
        self,
        state: GridPositionState,
        prices: List[float],
        cur_idx: int,
        sl_price: float,
        current_price: float,
    ) -> Optional[Tuple[List[GridLevelState], float]]:
        """
        Собирает уровни сетки для `prices` и ползунка `cur_idx`:
        - 100% остатка `state.position_qty` распределяется по уровням разгрузки (последний край забирает остаток округления);
        - уровни закупки получают симметричный `unit_qty`, но строго в рамках `allocated_notional_usd` и `initial_sl_risk_usd` (+tolerance).
        """
        sym = state.symbol
        side = state.side
        pos_qty = float(state.position_qty)
        spec = self.spec_manager.get_spec(sym)
        req_notional = (spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)) if spec else 0.0
        min_qty = spec.min_qty if spec else self.qty_zero_epsilon

        unload_idxs = (
            [i for i in range(cur_idx + 1, len(prices))]
            if side == "LONG"
            else [i for i in range(cur_idx - 1, -1, -1)]
        )
        acc_idxs = (
            [i for i in range(cur_idx - 1, -1, -1)]
            if side == "LONG"
            else [i for i in range(cur_idx + 1, len(prices))]
        )
        if not unload_idxs:
            return None

        fit = self._fit_unload_qty(sym, pos_qty, [prices[i] for i in unload_idxs], len(unload_idxs))
        if fit is None:
            return None
        n_u_eff, unit_qty = fit

        # Если уровней разгрузки больше, чем помещается по minNotional — берём ближайшие `n_u_eff` уровней до края
        if n_u_eff < len(unload_idxs):
            # Равномерно прореживаем разгрузочную зону, сохраняя финальный край разгрузки
            picked = [
                unload_idxs[int(round(k * (len(unload_idxs) - 1) / max(1, n_u_eff - 1)))]
                for k in range(n_u_eff)
            ]
            # Удаляем возможные дубликаты индексов, сохраняя порядок от якоря к краю
            active_unload = list(dict.fromkeys(picked))
            n_u_eff = len(active_unload)
            unit_qty = self.spec_manager.round_qty(sym, pos_qty / float(n_u_eff))
        else:
            active_unload = unload_idxs

        # Расчёт лимита бюджета и стоп-риска на новые закупочные уровни (жёсткий риск-менеджмент + люфт <= 2%)
        tol = 1.0 + self.grid_cfg.rebuild_risk_tolerance_ratio
        base_budget = state.allocated_notional_usd if state.allocated_notional_usd is not None else (pos_qty * current_price)
        rem_notional = max(0.0, (base_budget * tol) - (pos_qty * current_price))

        ep = state.avg_entry_price if state.avg_entry_price is not None else current_price
        cur_pos_risk = max(0.0, ((ep - sl_price) if side == "LONG" else (sl_price - ep)) * pos_qty)
        rem_sl_risk: Optional[float] = None
        if state.initial_sl_risk_usd is not None and state.initial_sl_risk_usd > 0.0:
            rem_sl_risk = max(0.0, (state.initial_sl_risk_usd * tol) - cur_pos_risk)

        active_acc: List[int] = []
        used_acc_notional = 0.0
        used_acc_risk = 0.0
        for idx in acc_idxs:
            px = prices[idx]
            lvl_notional = unit_qty * px
            if unit_qty < min_qty or lvl_notional < req_notional:
                continue
            lvl_risk = max(0.0, ((px - sl_price) if side == "LONG" else (sl_price - px)) * unit_qty)
            if used_acc_notional + lvl_notional > rem_notional:
                break
            if rem_sl_risk is not None and (used_acc_risk + lvl_risk) > rem_sl_risk:
                break
            active_acc.append(idx)
            used_acc_notional += lvl_notional
            used_acc_risk += lvl_risk

        # Собираем итоговый отсортированный список уровней: активные ACC + ANCHOR + активные UNLOAD
        selected_prices = sorted(set([prices[cur_idx]] + [prices[i] for i in active_acc] + [prices[i] for i in active_unload]))
        new_cur_idx = selected_prices.index(prices[cur_idx])

        # Распределяем ровно pos_qty по разгрузочным уровням (крайний забирает остаток округления)
        unload_pos_list = (
            [i for i in range(new_cur_idx + 1, len(selected_prices))]
            if side == "LONG"
            else [i for i in range(new_cur_idx - 1, -1, -1)]
        )
        if not unload_pos_list:
            return None
        n_total_eff = max(1, len(selected_prices) - 1)
        share = 1.0 / float(n_total_eff)

        unload_qtys: dict[int, float] = {}
        assigned = 0.0
        for pos_k, idx in enumerate(unload_pos_list):
            if pos_k == len(unload_pos_list) - 1:
                q_last = self.spec_manager.round_qty(sym, max(0.0, round(pos_qty - assigned, 10)))
                unload_qtys[idx] = q_last if q_last > 0.0 else unit_qty
            else:
                unload_qtys[idx] = unit_qty
                assigned += unit_qty

        levels: List[GridLevelState] = []
        for idx, px in enumerate(selected_prices):
            if idx == new_cur_idx:
                levels.append(
                    GridLevelState(
                        index=idx, price=px, role="ANCHOR", order_side=None,
                        base_qty=unit_qty, order_qty=0.0, volume_share_ratio=share, status="IDLE",
                    )
                )
            else:
                is_acc = (idx < new_cur_idx) if side == "LONG" else (idx > new_cur_idx)
                role = "ACCUMULATE" if is_acc else "UNLOAD"
                o_side = ("BUY" if is_acc else "SELL") if side == "LONG" else ("SELL" if is_acc else "BUY")
                q = unit_qty if is_acc else unload_qtys[idx]
                levels.append(
                    GridLevelState(
                        index=idx, price=px, role=role, order_side=o_side,
                        base_qty=unit_qty, order_qty=q, volume_share_ratio=share, status="IDLE",
                    )
                )
        return levels, unit_qty

    def plan_rebuild(
        self,
        state: GridPositionState,
        current_price: float,
        current_atr: Optional[float],
        now_ts_ms: int,
    ) -> RebuildPlan:
        if not self.is_due(state, now_ts_ms):
            return RebuildPlan("SKIP", "not_due")
        if current_atr is None or current_atr <= 0.0 or current_price <= 0.0 or state.position_qty <= self.qty_zero_epsilon:
            return RebuildPlan("SKIP", "invalid_inputs")

        sym = state.symbol
        side = state.side
        if self.grid_cfg.rebuild_anchor_mode == "current_price":
            return self._plan_from_current_price(state, sym, side, current_price, current_atr)
        return self._plan_from_entry_price(state, sym, side, current_price, current_atr)

    def _plan_from_current_price(
        self, state: GridPositionState, sym: str, side: str, cur_px: float, cur_atr: float
    ) -> RebuildPlan:
        spans = compute_atr_span_ratios(self.grid_cfg, cur_px, cur_atr)
        if spans is None:
            return RebuildPlan("SKIP", "invalid_spans")
        sl_ratio, tp_ratio = spans

        raw_sl = cur_px * (1.0 - sl_ratio) if side == "LONG" else cur_px * (1.0 + sl_ratio)
        sl_px = self.spec_manager.round_price(sym, raw_sl)
        if self.grid_cfg.sl_ratchet_only and state.stop_loss_price is not None:
            sl_px = max(state.stop_loss_price, sl_px) if side == "LONG" else min(state.stop_loss_price, sl_px)

        if (side == "LONG" and cur_px <= sl_px) or (side == "SHORT" and cur_px >= sl_px):
            return RebuildPlan("CLOSE_SL", f"cur_px={cur_px} breached rebuilt SL={sl_px}", stop_loss_price=sl_px)

        eff_sl_ratio = abs(cur_px - sl_px) / cur_px
        if eff_sl_ratio <= 1e-4:
            return RebuildPlan("CLOSE_SL", "effective SL distance collapsed to 0", stop_loss_price=sl_px)

        n_acc, n_unl = compute_interval_counts(
            eff_sl_ratio, tp_ratio, self.grid_cfg.target_step_ratio, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
        )
        ladder = build_atr_price_ladder(
            sym, side, cur_px, eff_sl_ratio, tp_ratio, n_acc, n_unl, self.grid_cfg.sl_gap_steps, self.spec_manager  # type: ignore[arg-type]
        )
        if ladder is None:
            return RebuildPlan("SKIP", "ladder_build_failed")
        prices, anchor_idx, built_sl = ladder
        built = self._build_levels_with_risk_cap(state, prices, anchor_idx, built_sl, cur_px)
        if built is None:
            return RebuildPlan("SKIP", "position_below_min_notional")
        levels, uq = built
        new_cur = next(l.index for l in levels if l.role == "ANCHOR")
        return RebuildPlan(
            action="REBUILD",
            reason=f"cur_px ATR rebuild (atr={cur_atr:.6g}, lvls={len(levels)}, sl={built_sl})",
            lower_price=levels[0].price,
            upper_price=levels[-1].price,
            stop_loss_price=built_sl,
            anchor_index=new_cur,
            cur_grid_index=new_cur,
            single_level_qty=uq,
            levels=levels,
        )

    def _plan_from_entry_price(
        self, state: GridPositionState, sym: str, side: str, cur_px: float, cur_atr: float
    ) -> RebuildPlan:
        origin_px = state.entry_price if (state.entry_price is not None and state.entry_price > 0.0) else cur_px
        spans = compute_atr_span_ratios(self.grid_cfg, origin_px, cur_atr)
        if spans is None:
            return RebuildPlan("SKIP", "invalid_spans")
        sl_ratio, tp_ratio = spans

        raw_sl = origin_px * (1.0 - sl_ratio) if side == "LONG" else origin_px * (1.0 + sl_ratio)
        raw_tp = origin_px * (1.0 + tp_ratio) if side == "LONG" else origin_px * (1.0 - tp_ratio)
        sl_px = self.spec_manager.round_price(sym, raw_sl)
        tp_px = self.spec_manager.round_price(sym, raw_tp)
        if self.grid_cfg.sl_ratchet_only and state.stop_loss_price is not None:
            sl_px = max(state.stop_loss_price, sl_px) if side == "LONG" else min(state.stop_loss_price, sl_px)

        if (side == "LONG" and cur_px <= sl_px) or (side == "SHORT" and cur_px >= sl_px):
            return RebuildPlan("CLOSE_SL", f"cur_px={cur_px} outside rebuilt entry SL={sl_px}", stop_loss_price=sl_px)
        if (side == "LONG" and cur_px >= tp_px) or (side == "SHORT" and cur_px <= tp_px):
            return RebuildPlan("CLOSE_TP", f"cur_px={cur_px} already past rebuilt entry TP={tp_px}", stop_loss_price=sl_px)

        eff_sl_ratio = abs(origin_px - sl_px) / origin_px
        if eff_sl_ratio <= 1e-4:
            return RebuildPlan("SKIP", "entry_sl_ratio_too_small")
        n_acc, n_unl = compute_interval_counts(
            eff_sl_ratio, tp_ratio, self.grid_cfg.target_step_ratio, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
        )
        ladder = build_atr_price_ladder(
            sym, side, origin_px, eff_sl_ratio, tp_ratio, n_acc, n_unl, self.grid_cfg.sl_gap_steps, self.spec_manager  # type: ignore[arg-type]
        )
        if ladder is None:
            return RebuildPlan("SKIP", "ladder_build_failed")
        prices, _, built_sl = ladder

        # Фиксируем якорь строго в текущей цене (0 случайно-маркетабельных лимиток при ребилде)
        cur_rounded = self.spec_manager.round_price(sym, cur_px)
        below = [p for p in prices if p < cur_rounded]
        above = [p for p in prices if p > cur_rounded]
        if side == "LONG" and not above:
            return RebuildPlan("CLOSE_TP", f"cur_px={cur_px} reached rebuilt entry TP={tp_px}", stop_loss_price=built_sl)
        if side == "SHORT" and not below:
            return RebuildPlan("CLOSE_TP", f"cur_px={cur_px} reached rebuilt entry TP={tp_px}", stop_loss_price=built_sl)
        anchored_prices = below + [cur_rounded] + above
        nearest = len(below)

        built = self._build_levels_with_risk_cap(state, anchored_prices, nearest, built_sl, cur_px)
        if built is None:
            return RebuildPlan("SKIP", "position_below_min_notional")
        levels, uq = built
        new_cur = next(l.index for l in levels if l.role == "ANCHOR")
        return RebuildPlan(
            action="REBUILD",
            reason=f"entry_px ATR rebuild (atr={cur_atr:.6g}, lvls={len(levels)}, sl={built_sl})",
            lower_price=levels[0].price,
            upper_price=levels[-1].price,
            stop_loss_price=built_sl,
            anchor_index=new_cur,
            cur_grid_index=new_cur,
            single_level_qty=uq,
            levels=levels,
        )
