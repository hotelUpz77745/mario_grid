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
from MarioGridBot.CORE.GRID.tail_merger import (
    build_levels_and_intervals,
    generate_candidate_steps,
    merge_outward_intervals,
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
    interval_qtys: List[float] = field(default_factory=list)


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

    def _build_levels_with_risk_cap(
        self,
        state: GridPositionState,
        prices: List[float],
        cur_idx: int,
        sl_price: float,
        current_price: float,
    ) -> Optional[Tuple[List[GridLevelState], List[float], float]]:
        """
        Собирает уровни ребилда с Tail Merging на глубоком разгрузочном хвосте и точными рёберными квантами:
        - 100% остатка `state.position_qty` распределяется в UNLOAD-зону без дрейфа (финальный край сохраняется);
        - остаточный бюджет `rem_notional` считается от себестоимости открытой позы (`avg_entry_price`), а не от текущей прибыли/просадки;
        - новые закупки строго ограничены исходным бюджетом и стоп-риском (+`rebuild_risk_tolerance_ratio`).
        """
        sym = state.symbol
        side = state.side
        pos_qty = self.spec_manager.round_qty(sym, float(state.position_qty))
        spec = self.spec_manager.get_spec(sym)
        req_notional = (spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)) if spec else 0.0
        min_qty = float(spec.min_qty) if spec else self.qty_zero_epsilon
        step_sz = float(spec.step_size) if spec else self.qty_zero_epsilon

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
        if not unload_idxs or not acc_idxs or pos_qty < min_qty:
            return None

        unload_prices_out = [prices[i] for i in unload_idxs]
        near_unl_px = unload_prices_out[0]
        max_afford = max(1, int((pos_qty * near_unl_px) // max(req_notional, 1e-9)))
        n_u_base = max(1, min(len(unload_prices_out), max_afford))

        # Подбираем шаблонный unit_qty <= pos_qty / n_u_base (чтобы последний край получил >= 0 без перерасхода)
        raw_step_q = self.spec_manager.round_qty(sym, pos_qty / float(n_u_base))
        if raw_step_q * float(n_u_base) > pos_qty + 1e-12 and raw_step_q > step_sz:
            raw_step_q = self.spec_manager.round_qty(sym, raw_step_q - step_sz)
        unit_qty = max(min_qty, raw_step_q)

        raw_out_qtys: List[float] = []
        assigned = 0.0
        for px_k in unload_prices_out:
            rem_left = self.spec_manager.round_qty(sym, max(0.0, pos_qty - assigned))
            if rem_left < min_qty:
                break
            if len(raw_out_qtys) < len(unload_prices_out) - 1 and (rem_left - unit_qty) >= min_qty:
                raw_out_qtys.append(unit_qty)
                assigned = round(assigned + unit_qty, 10)
            else:
                raw_out_qtys.append(rem_left)
                assigned = pos_qty
                break

        # Если позиция распределилась не до самого TP-края, растягиваем её от якоря с остатком на дальнем TP
        used_prices = unload_prices_out[: len(raw_out_qtys)]
        if len(raw_out_qtys) < len(unload_prices_out) and len(raw_out_qtys) >= 1:
            used_prices = unload_prices_out[: len(raw_out_qtys) - 1] + [unload_prices_out[-1]]

        unl_merged = merge_outward_intervals(
            sym, used_prices, raw_out_qtys, req_notional, min_qty, self.spec_manager, fallback_nearest_valid=True
        )
        if not unl_merged:
            return None

        # Edge 2 fix: считаем использованный бюджет по себестоимости позиции, а не по текущей цене
        tol = 1.0 + self.grid_cfg.rebuild_risk_tolerance_ratio
        ep = float(state.avg_entry_price or state.entry_price or current_price)
        base_budget = state.allocated_notional_usd if state.allocated_notional_usd is not None else (pos_qty * ep)
        rem_notional = max(0.0, (base_budget * tol) - (pos_qty * ep))

        cur_pos_risk = max(0.0, ((ep - sl_price) if side == "LONG" else (sl_price - ep)) * pos_qty)
        rem_sl_risk: Optional[float] = None
        if state.initial_sl_risk_usd is not None and state.initial_sl_risk_usd > 0.0:
            rem_sl_risk = max(0.0, (state.initial_sl_risk_usd * tol) - cur_pos_risk)

        acc_prices_raw = [prices[i] for i in acc_idxs]
        acc_candidates = (
            merge_outward_intervals(
                sym, acc_prices_raw, [unit_qty] * len(acc_prices_raw), req_notional, min_qty, self.spec_manager
            )
            or []
        )

        acc_kept: List[Tuple[float, float]] = []
        used_acc_notional = 0.0
        used_acc_risk = 0.0
        for px, aq in acc_candidates:
            lvl_notional = aq * px
            if aq < min_qty or lvl_notional < req_notional:
                continue
            lvl_risk = max(0.0, ((px - sl_price) if side == "LONG" else (sl_price - px)) * aq)
            if used_acc_notional + lvl_notional > rem_notional:
                break
            if rem_sl_risk is not None and (used_acc_risk + lvl_risk) > rem_sl_risk:
                break
            acc_kept.append((px, aq))
            used_acc_notional += lvl_notional
            used_acc_risk += lvl_risk

        assembled = build_levels_and_intervals(side, prices[cur_idx], acc_kept, unl_merged, unit_qty)
        if assembled is None:
            return None
        levels, interval_qtys, _ = assembled
        return levels, interval_qtys, unit_qty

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

        built: Optional[Tuple[List[GridLevelState], List[float], float]] = None
        used_sl = sl_px
        for step_r in generate_candidate_steps(self.grid_cfg.min_step_ratio, self.grid_cfg.max_step_ratio):
            n_acc, n_unl = compute_interval_counts(
                eff_sl_ratio, tp_ratio, step_r, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
            )
            ladder = build_atr_price_ladder(
                sym, side, cur_px, eff_sl_ratio, tp_ratio, n_acc, n_unl, self.grid_cfg.sl_gap_steps, self.spec_manager  # type: ignore[arg-type]
            )
            if ladder is None:
                continue
            prices, anchor_idx, built_sl = ladder
            cand = self._build_levels_with_risk_cap(state, prices, anchor_idx, built_sl, cur_px)
            if cand is not None:
                built = cand
                used_sl = built_sl
                break
        if built is None:
            return RebuildPlan("SKIP", "position_below_min_notional")
        levels, interval_qtys, uq = built
        new_cur = next(l.index for l in levels if l.role == "ANCHOR")
        return RebuildPlan(
            action="REBUILD",
            reason=f"cur_px ATR rebuild (atr={cur_atr:.6g}, lvls={len(levels)}, sl={used_sl})",
            lower_price=levels[0].price,
            upper_price=levels[-1].price,
            stop_loss_price=used_sl,
            anchor_index=new_cur,
            cur_grid_index=new_cur,
            single_level_qty=uq,
            levels=levels,
            interval_qtys=interval_qtys,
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
        cur_rounded = self.spec_manager.round_price(sym, cur_px)
        built: Optional[Tuple[List[GridLevelState], List[float], float]] = None
        used_sl = sl_px
        for step_r in generate_candidate_steps(self.grid_cfg.min_step_ratio, self.grid_cfg.max_step_ratio):
            n_acc, n_unl = compute_interval_counts(
                eff_sl_ratio, tp_ratio, step_r, self.grid_cfg.max_total_intervals, self.grid_cfg.sl_gap_steps
            )
            ladder = build_atr_price_ladder(
                sym, side, origin_px, eff_sl_ratio, tp_ratio, n_acc, n_unl, self.grid_cfg.sl_gap_steps, self.spec_manager  # type: ignore[arg-type]
            )
            if ladder is None:
                continue
            prices, _, built_sl = ladder
            below = [p for p in prices if p < cur_rounded]
            above = [p for p in prices if p > cur_rounded]
            if side == "LONG" and not above:
                return RebuildPlan("CLOSE_TP", f"cur_px={cur_px} reached rebuilt entry TP={tp_px}", stop_loss_price=built_sl)
            if side == "SHORT" and not below:
                return RebuildPlan("CLOSE_TP", f"cur_px={cur_px} reached rebuilt entry TP={tp_px}", stop_loss_price=built_sl)
            anchored_prices = below + [cur_rounded] + above
            nearest = len(below)
            cand = self._build_levels_with_risk_cap(state, anchored_prices, nearest, built_sl, cur_px)
            if cand is not None:
                built = cand
                used_sl = built_sl
                break
        if built is None:
            return RebuildPlan("SKIP", "position_below_min_notional")
        levels, interval_qtys, uq = built
        new_cur = next(l.index for l in levels if l.role == "ANCHOR")
        return RebuildPlan(
            action="REBUILD",
            reason=f"entry_px ATR rebuild (atr={cur_atr:.6g}, lvls={len(levels)}, sl={used_sl})",
            lower_price=levels[0].price,
            upper_price=levels[-1].price,
            stop_loss_price=used_sl,
            anchor_index=new_cur,
            cur_grid_index=new_cur,
            single_level_qty=uq,
            levels=levels,
            interval_qtys=interval_qtys,
        )
