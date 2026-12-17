# Path: MarioGridBot/CORE/GRID/grid_builder.py
# Role: Билдер ATR-диапазонной Ping-Pong сетки (sl_atr_mult / tp_atr_mult / target_step_pct + 3 политики ATR-капа) и сайзер капитала

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from MarioGridBot.CORE.config_loader import GridConfig, SizingConfig
from MarioGridBot.CORE.GRID.tail_merger import (
    build_levels_and_intervals,
    generate_candidate_steps,
    merge_outward_intervals,
)
from MarioGridBot.CORE.models import GridLevelState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager


@dataclass(frozen=True, slots=True)
class GridBlueprint:
    """Полный валидируемый чертёж ATR-сетки до отправки рыночного входа на биржу."""

    symbol: str
    side: SideType
    grid_mode: str
    atr_cap_mode: str
    entry_atr: float
    entry_price: float
    allocated_notional_usd: float
    initial_sl_risk_usd: float
    initial_entry_qty: float
    single_level_qty: float
    anchor_index: int
    lower_price: float
    upper_price: float
    stop_loss_price: float
    levels: List[GridLevelState]
    interval_qtys: List[float] = field(default_factory=list)


def compute_atr_span_ratios(
    grid_cfg: GridConfig,
    ref_price: float,
    atr: float,
) -> Optional[Tuple[float, float]]:
    """
    Вычисляет доли диапазона закупки/SL (`sl_ratio`) и разгрузки/TP (`tp_ratio`) от `ref_price` и `ATR`:
    - при `atr_cap_mode == 'cap_sl_pct'` подрезает `sl_ratio` сверху по `max_sl_span_ratio`,
      пропорционально сохраняя соотношение сторон `tp_atr_mult / sl_atr_mult`.
    """
    if ref_price <= 0.0 or atr <= 0.0:
        return None
    raw_sl = (grid_cfg.sl_atr_mult * atr) / ref_price
    raw_tp = (grid_cfg.tp_atr_mult * atr) / ref_price
    if raw_sl <= 1e-6 or raw_tp <= 1e-6:
        return None

    if grid_cfg.atr_cap_mode == "cap_sl_pct" and raw_sl > grid_cfg.max_sl_span_ratio:
        scale = grid_cfg.max_sl_span_ratio / raw_sl
        sl_ratio = grid_cfg.max_sl_span_ratio
        tp_ratio = raw_tp * scale
    else:
        sl_ratio = raw_sl
        tp_ratio = raw_tp

    if (
        grid_cfg.atr_cap_mode == "cap_sl_pct"
        and grid_cfg.max_tp_span_ratio is not None
        and grid_cfg.max_tp_span_ratio > 0.0
        and tp_ratio > grid_cfg.max_tp_span_ratio
    ):
        tp_ratio = float(grid_cfg.max_tp_span_ratio)

    # Защита от ухода цен в <= 0 для LONG на экстремальной волатильности
    if sl_ratio > 0.85:
        scale = 0.85 / sl_ratio
        sl_ratio = 0.85
        tp_ratio *= scale
    return sl_ratio, tp_ratio


def compute_interval_counts(
    sl_ratio: float,
    tp_ratio: float,
    target_step_ratio: float,
    max_total_intervals: int,
    sl_gap_steps: Optional[float],
) -> Tuple[int, int]:
    """
    Рассчитывает число уровней закупки `n_acc` и разгрузки `n_unload` из среднего отступа `target_step_ratio`.
    Учитывает зазор `sl_gap_steps` между внешним уровнем закупки и стоп-лоссом.
    """
    gap = max(0.0, float(sl_gap_steps)) if sl_gap_steps is not None else 0.0
    raw_acc = max(1, int(round((sl_ratio / target_step_ratio) - gap)))
    raw_unl = max(1, int(round(tp_ratio / target_step_ratio)))
    if raw_acc + raw_unl <= max_total_intervals:
        return raw_acc, raw_unl

    ratio_unl = tp_ratio / (sl_ratio + tp_ratio)
    n_unl = max(1, min(max_total_intervals - 1, int(round(max_total_intervals * ratio_unl))))
    n_acc = max(1, max_total_intervals - n_unl)
    return n_acc, n_unl


def build_atr_price_ladder(
    symbol: str,
    side: SideType,
    anchor_px: float,
    sl_ratio: float,
    tp_ratio: float,
    n_acc: int,
    n_unload: int,
    sl_gap_steps: Optional[float],
    spec_manager: SpecManager,
) -> Optional[Tuple[List[float], int, float]]:
    """
    Строит строго возрастающую лестницу цен (`n_acc + n_unload + 1` точек), индекс якоря и точную цену `SL`:
    - `SL` лежит ровно на дистанции `sl_ratio` от `anchor_px`;
    - `n_acc` закупочных уровней распределены равномерно строго внутри `[anchor_px .. SL)` с зазором `sl_gap_steps`;
    - `n_unload` разгрузочных уровней распределены равномерно до края `tp_ratio`.
    """
    if anchor_px <= 0.0 or n_acc < 1 or n_unload < 1:
        return None
    sym = symbol.upper().strip()
    gap = max(0.0, float(sl_gap_steps)) if sl_gap_steps is not None else 0.0
    acc_denom = float(n_acc) + gap
    acc_step = (anchor_px * sl_ratio) / acc_denom
    unl_step = (anchor_px * tp_ratio) / float(n_unload)
    if acc_step <= 0.0 or unl_step <= 0.0:
        return None

    if side == "LONG":
        sl_raw = anchor_px * (1.0 - sl_ratio)
        if sl_raw <= 0.0:
            return None
        anchor_idx = n_acc
        raw_prices = (
            [anchor_px - (n_acc - i) * acc_step for i in range(n_acc)]
            + [anchor_px]
            + [anchor_px + (j + 1) * unl_step for j in range(n_unload)]
        )
    else:
        sl_raw = anchor_px * (1.0 + sl_ratio)
        anchor_idx = n_unload
        raw_prices = (
            [anchor_px - (n_unload - i) * unl_step for i in range(n_unload)]
            + [anchor_px]
            + [anchor_px + (j + 1) * acc_step for j in range(n_acc)]
        )

    if any(p <= 0.0 for p in raw_prices):
        return None
    prices = [spec_manager.round_price(sym, p) for p in raw_prices]
    sl_price = spec_manager.round_price(sym, sl_raw)
    if sl_price <= 0.0:
        return None
    for i in range(len(prices) - 1):
        if prices[i] >= prices[i + 1]:
            return None
    if side == "LONG" and sl_price >= prices[0]:
        return None
    if side == "SHORT" and sl_price <= prices[-1]:
        return None
    return prices, anchor_idx, sl_price


class GridCapitalSizer:
    """
    Единый сайзер бюджета 1 сетки в USDT (без плеча в расчётах — 4 режима):
    1. fixed: фиксированный номинал в USDT.
    2. reinvest: доля от текущего equity.
    3. risk_parity_grid: точный расчёт бюджета по границе риска до SL при полном доборе закупочной зоны.
    4. reinvest_risk_parity_grid: то же, но min/max коридор (и фикс-риск фоллбек) масштабируются от equity / start_balance_usd.
    """

    def __init__(
        self,
        cfg: SizingConfig,
        symbol_configs: Optional[Dict[str, SizingConfig]] = None,
    ):
        self.cfg = cfg
        self.symbol_configs: Dict[str, SizingConfig] = (
            {str(k).upper().strip(): v for k, v in symbol_configs.items()} if symbol_configs else {}
        )

    def sizing_for(self, symbol: Optional[str] = None) -> SizingConfig:
        if symbol is None:
            return self.cfg
        sym_u = str(symbol).upper().strip()
        return self.symbol_configs[sym_u] if sym_u in self.symbol_configs else self.cfg

    def compute_grid_notional_usd(
        self,
        equity_usd: float,
        confidence_multiplier: float,
        entry_price: float,
        stop_loss_price: float,
        initial_capital_share: float,
        accumulate_price_shares: List[Tuple[float, float]],
        symbol: Optional[str] = None,
    ) -> float:
        active_cfg = self.sizing_for(symbol)
        mode = active_cfg.mode
        conf = max(0.01, float(confidence_multiplier))

        if mode == "fixed":
            mult = conf if active_cfg.fixed_apply_multipliers else 1.0
            return max(0.0, active_cfg.fixed_notional_usd * mult)

        if mode == "reinvest":
            mult = conf if active_cfg.reinvest_apply_multipliers else 1.0
            return max(0.0, float(equity_usd) * active_cfg.reinvest_notional_equity_ratio * mult)

        scale = (
            max(0.0, float(equity_usd) / float(active_cfg.start_balance_usd))
            if (mode == "reinvest_risk_parity_grid" and active_cfg.start_balance_usd and active_cfg.start_balance_usd > 0.0)
            else 1.0
        )
        eff_min = active_cfg.risk_min_notional_usd * scale
        eff_max = active_cfg.risk_max_notional_usd * scale

        unit_loss = 0.0
        if entry_price > 0.0:
            unit_loss += initial_capital_share * (abs(entry_price - stop_loss_price) / entry_price)
        for acc_px, acc_share in accumulate_price_shares:
            if acc_px > 0.0:
                unit_loss += acc_share * (abs(acc_px - stop_loss_price) / acc_px)

        if unit_loss <= 1e-9:
            return eff_min

        if active_cfg.risk_per_trade_equity_ratio is not None:
            target_risk_usd = max(0.0, float(equity_usd) * active_cfg.risk_per_trade_equity_ratio)
        else:
            target_risk_usd = active_cfg.risk_per_trade_usd * scale

        mult = conf if active_cfg.risk_apply_multipliers else 1.0
        raw_notional = (target_risk_usd / unit_loss) * mult
        return max(eff_min, min(eff_max, raw_notional))


class AtrRangeGridBuilder:
    """
    Чистый ATR-диапазонный билдер Ping-Pong сетки:
    - 3 главных параметра: `sl_atr_mult` (риск/добор), `tp_atr_mult` (разгрузка/тейк), `target_step_pct` (средний шаг);
    - 3 политики высокого ATR: `cap_sl_pct` (база), `auto_widen_step`, `strict_skip`.
    """

    def __init__(
        self,
        grid_cfg: GridConfig,
        sizer: GridCapitalSizer,
        spec_manager: SpecManager,
        min_notional_safety_ratio: float = 0.05,
    ):
        self.grid_cfg = grid_cfg
        self.sizer = sizer
        self.spec_manager = spec_manager
        self.min_notional_safety_ratio = float(min_notional_safety_ratio)

    def _assemble_blueprint(
        self,
        sym: str,
        side: SideType,
        entry_price: float,
        entry_atr: float,
        sl_ratio: float,
        tp_ratio: float,
        n_acc: int,
        n_unload: int,
        equity_usd: float,
        size_multiplier: float,
        apply_tail_merge: bool = False,
    ) -> Optional[GridBlueprint]:
        ladder = build_atr_price_ladder(
            symbol=sym,
            side=side,
            anchor_px=entry_price,
            sl_ratio=sl_ratio,
            tp_ratio=tp_ratio,
            n_acc=n_acc,
            n_unload=n_unload,
            sl_gap_steps=self.grid_cfg.sl_gap_steps,
            spec_manager=self.spec_manager,
        )
        if ladder is None:
            return None
        prices, anchor_idx, sl_price = ladder
        n_total = n_acc + n_unload
        anchor_px = prices[anchor_idx]
        share_per_lvl = 1.0 / float(n_total)
        init_share = float(n_unload) * share_per_lvl
        acc_shares: List[Tuple[float, float]] = [
            (prices[i], share_per_lvl)
            for i in range(len(prices))
            if (i < anchor_idx if side == "LONG" else i > anchor_idx)
        ]

        notional_usd = self.sizer.compute_grid_notional_usd(
            equity_usd=equity_usd,
            confidence_multiplier=size_multiplier,
            entry_price=anchor_px,
            stop_loss_price=sl_price,
            initial_capital_share=init_share,
            accumulate_price_shares=acc_shares,
            symbol=sym,
        )
        unit_qty = self.spec_manager.round_qty(sym, (notional_usd / float(n_total)) / anchor_px)
        if unit_qty <= 0.0:
            return None

        acc_prices_out = (
            [prices[i] for i in range(anchor_idx - 1, -1, -1)]
            if side == "LONG"
            else [prices[i] for i in range(anchor_idx + 1, len(prices))]
        )
        unl_prices_out = (
            [prices[i] for i in range(anchor_idx + 1, len(prices))]
            if side == "LONG"
            else [prices[i] for i in range(anchor_idx - 1, -1, -1)]
        )
        acc_qtys_out = [unit_qty] * len(acc_prices_out)
        unl_qtys_out = [unit_qty] * len(unl_prices_out)

        spec = self.spec_manager.get_spec(sym)
        if apply_tail_merge and spec is not None:
            req_notional = spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)
            # Требуем 1x шаг возле рынка; сливаем только дальние хвосты диапазона
            if (unit_qty * min(acc_prices_out[0], unl_prices_out[0])) < req_notional:
                return None
            acc_merged = merge_outward_intervals(
                sym, acc_prices_out, acc_qtys_out, req_notional, float(spec.min_qty), self.spec_manager
            )
            unl_merged = merge_outward_intervals(
                sym, unl_prices_out, unl_qtys_out, req_notional, float(spec.min_qty), self.spec_manager
            )
            if acc_merged is None or unl_merged is None:
                return None
        else:
            acc_merged = list(zip(acc_prices_out, acc_qtys_out))
            unl_merged = list(zip(unl_prices_out, unl_qtys_out))

        built = build_levels_and_intervals(side, anchor_px, acc_merged, unl_merged, unit_qty)
        if built is None:
            return None
        levels, interval_qtys, new_anchor_idx = built
        init_qty = self.spec_manager.round_qty(sym, sum(q for _, q in unl_merged))
        if init_qty <= 0.0:
            return None

        sl_risk = abs(anchor_px - sl_price) * init_qty
        for lvl in levels:
            if lvl.role == "ACCUMULATE":
                sl_risk += abs(lvl.price - sl_price) * lvl.order_qty

        return GridBlueprint(
            symbol=sym,
            side=side,
            grid_mode=self.grid_cfg.mode,
            atr_cap_mode=self.grid_cfg.atr_cap_mode,
            entry_atr=float(entry_atr),
            entry_price=anchor_px,
            allocated_notional_usd=notional_usd,
            initial_sl_risk_usd=max(0.0, sl_risk),
            initial_entry_qty=init_qty,
            single_level_qty=unit_qty,
            anchor_index=new_anchor_idx,
            lower_price=levels[0].price,
            upper_price=levels[-1].price,
            stop_loss_price=sl_price,
            levels=levels,
            interval_qtys=interval_qtys,
        )

    def _is_valid_bp(self, sym: str, bp: Optional[GridBlueprint]) -> bool:
        if bp is None:
            return False
        spec = self.spec_manager.get_spec(sym)
        if spec is None:
            return True
        req_notional = spec.min_notional_usd * (1.0 + self.min_notional_safety_ratio)
        if bp.single_level_qty < spec.min_qty or not self.spec_manager.check_min_notional(
            sym, bp.initial_entry_qty, bp.entry_price, safety_ratio=self.min_notional_safety_ratio
        ):
            return False
        for lvl in bp.levels:
            if lvl.role == "ANCHOR":
                continue
            q = lvl.order_qty if lvl.order_qty > 0.0 else lvl.base_qty
            if q < spec.min_qty or (q * lvl.price) < req_notional:
                return False
        return True

    def build(
        self,
        symbol: str,
        side: SideType,
        entry_price: float,
        entry_atr: Optional[float],
        equity_usd: float,
        size_multiplier: float,
    ) -> Optional[GridBlueprint]:
        sym = symbol.upper().strip()
        if entry_atr is None or entry_atr <= 0.0 or entry_price <= 0.0:
            return None
        spans = compute_atr_span_ratios(self.grid_cfg, entry_price, entry_atr)
        if spans is None:
            return None
        sl_ratio, tp_ratio = spans

        # 1. Ищем максимально плотный шаг в [min_step_ratio .. max_step_ratio] с Tail Merging в дальнем хвосте
        for step_r in generate_candidate_steps(self.grid_cfg.min_step_ratio, self.grid_cfg.max_step_ratio):
            n_acc, n_unl = compute_interval_counts(
                sl_ratio=sl_ratio, tp_ratio=tp_ratio, target_step_ratio=step_r,
                max_total_intervals=self.grid_cfg.max_total_intervals, sl_gap_steps=self.grid_cfg.sl_gap_steps,
            )
            bp = self._assemble_blueprint(
                sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_acc, n_unl, equity_usd, size_multiplier,
                apply_tail_merge=True,
            )
            if self._is_valid_bp(sym, bp):
                return bp

        # 2. Мягкое укрупнение при малом бюджете для cap_sl_pct / auto_widen_step (или strict_skip выход)
        n_acc, n_unload = compute_interval_counts(
            sl_ratio=sl_ratio, tp_ratio=tp_ratio, target_step_ratio=self.grid_cfg.max_step_ratio,
            max_total_intervals=self.grid_cfg.max_total_intervals, sl_gap_steps=self.grid_cfg.sl_gap_steps,
        )
        bp = self._assemble_blueprint(
            sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_acc, n_unload, equity_usd, size_multiplier,
            apply_tail_merge=False,
        )
        if self.grid_cfg.atr_cap_mode == "strict_skip":
            return bp

        ratio_unl = tp_ratio / (sl_ratio + tp_ratio)
        cur_total = max(2, n_acc + n_unload - 1)
        while cur_total >= 2:
            n_u = max(1, min(cur_total - 1, int(round(cur_total * ratio_unl))))
            n_a = max(1, cur_total - n_u)
            cand = self._assemble_blueprint(
                sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_a, n_u, equity_usd, size_multiplier,
                apply_tail_merge=True,
            )
            if self._is_valid_bp(sym, cand):
                return cand
            cand_raw = self._assemble_blueprint(
                sym, side, entry_price, entry_atr, sl_ratio, tp_ratio, n_a, n_u, equity_usd, size_multiplier,
                apply_tail_merge=False,
            )
            if self._is_valid_bp(sym, cand_raw):
                return cand_raw
            bp = cand_raw if cand_raw is not None else bp
            cur_total -= 1
        return bp


class GridBuilderFactory:
    """Фабрика билдеров сетки (единая точка создания AtrRangeGridBuilder)."""

    @staticmethod
    def create(
        grid_cfg: GridConfig,
        sizer: GridCapitalSizer,
        spec_manager: SpecManager,
        min_notional_safety_ratio: float = 0.05,
    ) -> AtrRangeGridBuilder:
        if grid_cfg.mode == "atr_range":
            return AtrRangeGridBuilder(grid_cfg, sizer, spec_manager, min_notional_safety_ratio)
        raise ValueError(f"Unsupported grid.mode: '{grid_cfg.mode}'")
