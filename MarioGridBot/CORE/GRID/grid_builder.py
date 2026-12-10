# Path: MarioGridBot/CORE/GRID/grid_builder.py
# Role: Билдеры сеток (арифметическая и кастомная JSON/Фибоначчи), расчёт SL и сайзер бюджета (fixed/reinvest/risk_parity_grid)

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import List, Optional, Tuple

from MarioGridBot.CORE.config_loader import GridConfig, SizingConfig
from MarioGridBot.CORE.models import GridLevelState, SideType
from MarioGridBot.CORE.spec_manager import SpecManager


@dataclass(frozen=True, slots=True)
class GridBlueprint:
    """Полный валидируемый чертёж сетки до отправки рыночного входа на биржу."""

    symbol: str
    side: SideType
    grid_mode: str
    zone_ratio_mode: str
    unload_zone_ratio: float
    entry_price: float
    allocated_notional_usd: float
    initial_entry_qty: float
    single_level_qty: float
    anchor_index: int
    lower_price: float
    upper_price: float
    stop_loss_price: float
    levels: List[GridLevelState]


def compute_grid_stop_loss(
    symbol: str,
    side: SideType,
    sorted_prices: List[float],
    sl_gap_steps: Optional[float],
    sl_extra_offset_ratio: Optional[float],
    spec_manager: SpecManager,
) -> Optional[float]:
    """
    Вычисляет стоп-лосс от внешнего края закупочной зоны сетки (+ опциональный зазор в шагах сетки и/или доле):
    - для LONG: min(prices) - gap - extra
    - для SHORT: max(prices) + gap + extra
    """
    if len(sorted_prices) < 2:
        return None
    if side == "LONG":
        edge = sorted_prices[0]
        outer_step = abs(sorted_prices[1] - sorted_prices[0])
        gap = (outer_step * sl_gap_steps) if sl_gap_steps is not None else 0.0
        extra = (edge * sl_extra_offset_ratio) if sl_extra_offset_ratio is not None else 0.0
        raw_sl = edge - gap - extra
        if raw_sl <= 0.0:
            return None
        return spec_manager.round_price(symbol, raw_sl)

    edge = sorted_prices[-1]
    outer_step = abs(sorted_prices[-1] - sorted_prices[-2])
    gap = (outer_step * sl_gap_steps) if sl_gap_steps is not None else 0.0
    extra = (edge * sl_extra_offset_ratio) if sl_extra_offset_ratio is not None else 0.0
    raw_sl = edge + gap + extra
    return spec_manager.round_price(symbol, raw_sl)


class GridCapitalSizer:
    """
    Единый сайзер бюджета 1 сетки в USDT (без плеча в расчётах — 3 режима по образцу Mario):
    1. fixed: фиксированный номинал в USDT.
    2. reinvest: доля от текущего equity.
    3. risk_parity_grid: точный расчёт бюджета по границе риска до SL при полном доборе закупочной зоны.
    """

    def __init__(self, cfg: SizingConfig):
        self.cfg = cfg

    def compute_grid_notional_usd(
        self,
        equity_usd: float,
        confidence_multiplier: float,
        entry_price: float,
        stop_loss_price: float,
        initial_capital_share: float,
        accumulate_price_shares: List[Tuple[float, float]],
    ) -> float:
        mode = self.cfg.mode
        conf = max(0.01, float(confidence_multiplier))

        if mode == "fixed":
            mult = conf if self.cfg.fixed_apply_multipliers else 1.0
            return max(0.0, self.cfg.fixed_notional_usd * mult)

        if mode == "reinvest":
            mult = conf if self.cfg.reinvest_apply_multipliers else 1.0
            return max(0.0, float(equity_usd) * self.cfg.reinvest_notional_equity_ratio * mult)

        # risk_parity_grid: точный убыток на 1 USDT капитала сетки при полном заполнении закупочной зоны до SL
        unit_loss = 0.0
        if entry_price > 0.0:
            unit_loss += initial_capital_share * (abs(entry_price - stop_loss_price) / entry_price)
        for acc_px, acc_share in accumulate_price_shares:
            if acc_px > 0.0:
                unit_loss += acc_share * (abs(acc_px - stop_loss_price) / acc_px)

        if unit_loss <= 1e-9:
            return self.cfg.risk_min_notional_usd

        if self.cfg.risk_per_trade_equity_ratio is not None:
            target_risk_usd = max(0.0, float(equity_usd) * self.cfg.risk_per_trade_equity_ratio)
        else:
            target_risk_usd = self.cfg.risk_per_trade_usd

        mult = conf if self.cfg.risk_apply_multipliers else 1.0
        raw_notional = (target_risk_usd / unit_loss) * mult
        return max(self.cfg.risk_min_notional_usd, min(self.cfg.risk_max_notional_usd, raw_notional))


class BaseGridBuilder(ABC):
    """Абстрактный генератор чертежа сетки (Strategy Pattern)."""

    def __init__(self, grid_cfg: GridConfig, sizer: GridCapitalSizer, spec_manager: SpecManager):
        self.grid_cfg = grid_cfg
        self.sizer = sizer
        self.spec_manager = spec_manager

    @abstractmethod
    def build(
        self,
        symbol: str,
        side: SideType,
        entry_price: float,
        unload_zone_ratio: float,
        zone_ratio_mode: str,
        equity_usd: float,
        confidence_multiplier: float,
    ) -> Optional[GridBlueprint]:
        raise NotImplementedError


class ArithmeticGridBuilder(BaseGridBuilder):
    """
    Классическая арифметическая сетка:
    - шаг delta_p = entry_price * step_ratio;
    - уровни строго отсортированы по возрастанию цены 0 .. N;
    - единый объём контрактов на каждый рабочий интервал (unit_qty) гарантирует точный баланс Ping-Pong.
    """

    def build(
        self,
        symbol: str,
        side: SideType,
        entry_price: float,
        unload_zone_ratio: float,
        zone_ratio_mode: str,
        equity_usd: float,
        confidence_multiplier: float,
    ) -> Optional[GridBlueprint]:
        sym = symbol.upper().strip()
        n = int(self.grid_cfg.arithmetic_total_intervals)
        if n < 2 or entry_price <= 0.0:
            return None

        unload_count = max(1, min(n - 1, int(round(n * unload_zone_ratio))))
        acc_count = n - unload_count
        anchor_idx = acc_count if side == "LONG" else unload_count

        delta_p = entry_price * self.grid_cfg.arithmetic_step_ratio
        if delta_p <= 0.0:
            return None

        prices: List[float] = []
        for idx in range(n + 1):
            raw_px = entry_price + (idx - anchor_idx) * delta_p
            if raw_px <= 0.0:
                return None
            prices.append(self.spec_manager.round_price(sym, raw_px))

        sl_price = compute_grid_stop_loss(
            symbol=sym,
            side=side,
            sorted_prices=prices,
            sl_gap_steps=self.grid_cfg.sl_gap_steps,
            sl_extra_offset_ratio=self.grid_cfg.sl_extra_offset_ratio,
            spec_manager=self.spec_manager,
        )
        if sl_price is None:
            return None

        anchor_px = prices[anchor_idx]
        share_per_lvl = 1.0 / float(n)
        init_share = unload_count * share_per_lvl
        acc_shares: List[Tuple[float, float]] = [
            (prices[i], share_per_lvl)
            for i in range(n + 1)
            if (i < anchor_idx if side == "LONG" else i > anchor_idx)
        ]

        notional_usd = self.sizer.compute_grid_notional_usd(
            equity_usd=equity_usd,
            confidence_multiplier=confidence_multiplier,
            entry_price=anchor_px,
            stop_loss_price=sl_price,
            initial_capital_share=init_share,
            accumulate_price_shares=acc_shares,
        )
        unit_qty = self.spec_manager.round_qty(sym, (notional_usd / float(n)) / anchor_px)
        if unit_qty <= 0.0:
            return None

        levels: List[GridLevelState] = []
        for idx, px in enumerate(prices):
            if idx == anchor_idx:
                levels.append(
                    GridLevelState(
                        index=idx,
                        price=px,
                        role="ANCHOR",
                        order_side=None,
                        base_qty=unit_qty,
                        order_qty=0.0,
                        volume_share_ratio=share_per_lvl,
                        status="IDLE",
                    )
                )
            else:
                is_acc = (idx < anchor_idx) if side == "LONG" else (idx > anchor_idx)
                role = "ACCUMULATE" if is_acc else "UNLOAD"
                o_side = ("BUY" if is_acc else "SELL") if side == "LONG" else ("SELL" if is_acc else "BUY")
                levels.append(
                    GridLevelState(
                        index=idx,
                        price=px,
                        role=role,  # type: ignore[arg-type]
                        order_side=o_side,  # type: ignore[arg-type]
                        base_qty=unit_qty,
                        order_qty=unit_qty,
                        volume_share_ratio=share_per_lvl,
                        status="IDLE",
                    )
                )

        initial_qty = self.spec_manager.round_qty(sym, unit_qty * unload_count)
        return GridBlueprint(
            symbol=sym,
            side=side,
            grid_mode="arithmetic",
            zone_ratio_mode=zone_ratio_mode,
            unload_zone_ratio=unload_count / float(n),
            entry_price=anchor_px,
            allocated_notional_usd=notional_usd,
            initial_entry_qty=initial_qty,
            single_level_qty=unit_qty,
            anchor_index=anchor_idx,
            lower_price=prices[0],
            upper_price=prices[-1],
            stop_loss_price=sl_price,
            levels=levels,
        )


class CustomJsonGridBuilder(BaseGridBuilder):
    """
    Кастомная сетка из JSON (геометрическая / Фибоначчи с произвольными отступами и весами объёмов):
    - для LONG: accumulate_levels откладываются вниз, unload_levels вверх;
    - для SHORT: зеркально (unload_levels вниз, accumulate_levels вверх);
    - начальный MARKET-вход равен сумме объёмов всех unload_levels.
    """

    def build(
        self,
        symbol: str,
        side: SideType,
        entry_price: float,
        unload_zone_ratio: float,
        zone_ratio_mode: str,
        equity_usd: float,
        confidence_multiplier: float,
    ) -> Optional[GridBlueprint]:
        sym = symbol.upper().strip()
        acc_specs = sorted(self.grid_cfg.custom_accumulate_levels, key=lambda x: x.offset_ratio)
        unl_specs = sorted(self.grid_cfg.custom_unload_levels, key=lambda x: x.offset_ratio)
        if not acc_specs or not unl_specs or entry_price <= 0.0:
            return None

        acc_w_sum = sum(x.volume_weight_ratio for x in acc_specs)
        unl_w_sum = sum(x.volume_weight_ratio for x in unl_specs)
        if acc_w_sum <= 0.0 or unl_w_sum <= 0.0:
            return None

        anchor_px = self.spec_manager.round_price(sym, entry_price)
        unl_share_total = max(0.05, min(0.95, self.grid_cfg.custom_unload_capital_share_ratio))
        acc_share_total = 1.0 - unl_share_total

        # Формируем уровни строго в порядке возрастания цены: [нижние ..., anchor, ... верхние]
        raw_nodes: List[Tuple[float, str, float]] = []  # (price, role, capital_share)
        if side == "LONG":
            for spec in reversed(acc_specs):
                px = self.spec_manager.round_price(sym, entry_price * (1.0 - spec.offset_ratio))
                if px <= 0.0:
                    return None
                raw_nodes.append((px, "ACCUMULATE", acc_share_total * (spec.volume_weight_ratio / acc_w_sum)))
            anchor_idx = len(raw_nodes)
            raw_nodes.append((anchor_px, "ANCHOR", 0.0))
            for spec in unl_specs:
                px = self.spec_manager.round_price(sym, entry_price * (1.0 + spec.offset_ratio))
                raw_nodes.append((px, "UNLOAD", unl_share_total * (spec.volume_weight_ratio / unl_w_sum)))
        else:
            for spec in reversed(unl_specs):
                px = self.spec_manager.round_price(sym, entry_price * (1.0 - spec.offset_ratio))
                if px <= 0.0:
                    return None
                raw_nodes.append((px, "UNLOAD", unl_share_total * (spec.volume_weight_ratio / unl_w_sum)))
            anchor_idx = len(raw_nodes)
            raw_nodes.append((anchor_px, "ANCHOR", 0.0))
            for spec in acc_specs:
                px = self.spec_manager.round_price(sym, entry_price * (1.0 + spec.offset_ratio))
                raw_nodes.append((px, "ACCUMULATE", acc_share_total * (spec.volume_weight_ratio / acc_w_sum)))

        prices = [n[0] for n in raw_nodes]
        sl_price = compute_grid_stop_loss(
            symbol=sym,
            side=side,
            sorted_prices=prices,
            sl_gap_steps=self.grid_cfg.sl_gap_steps,
            sl_extra_offset_ratio=self.grid_cfg.sl_extra_offset_ratio,
            spec_manager=self.spec_manager,
        )
        if sl_price is None:
            return None

        acc_price_shares = [(px, sh) for px, role, sh in raw_nodes if role == "ACCUMULATE"]
        notional_usd = self.sizer.compute_grid_notional_usd(
            equity_usd=equity_usd,
            confidence_multiplier=confidence_multiplier,
            entry_price=anchor_px,
            stop_loss_price=sl_price,
            initial_capital_share=unl_share_total,
            accumulate_price_shares=acc_price_shares,
        )

        levels: List[GridLevelState] = []
        unload_qtys: List[float] = []
        all_qtys: List[float] = []
        for idx, (px, role, cap_share) in enumerate(raw_nodes):
            if role == "ANCHOR":
                levels.append(
                    GridLevelState(
                        index=idx,
                        price=px,
                        role="ANCHOR",
                        order_side=None,
                        base_qty=0.0,
                        order_qty=0.0,
                        volume_share_ratio=None,
                        status="IDLE",
                    )
                )
                continue
            ref_px = anchor_px if role == "UNLOAD" else px
            qty = self.spec_manager.round_qty(sym, (notional_usd * cap_share) / ref_px)
            o_side = (
                ("BUY" if role == "ACCUMULATE" else "SELL")
                if side == "LONG"
                else ("SELL" if role == "ACCUMULATE" else "BUY")
            )
            if role == "UNLOAD":
                unload_qtys.append(qty)
            all_qtys.append(qty)
            levels.append(
                GridLevelState(
                    index=idx,
                    price=px,
                    role=role,  # type: ignore[arg-type]
                    order_side=o_side,  # type: ignore[arg-type]
                    base_qty=qty,
                    order_qty=qty,
                    volume_share_ratio=cap_share,
                    status="IDLE",
                )
            )

        if not unload_qtys or min(all_qtys) <= 0.0:
            return None

        # Присваиваем anchor минимальный base_qty на случай будущего пинг-понг сдвига
        min_lvl_qty = min(all_qtys)
        levels[anchor_idx].base_qty = min_lvl_qty
        initial_qty = self.spec_manager.round_qty(sym, sum(unload_qtys))

        return GridBlueprint(
            symbol=sym,
            side=side,
            grid_mode="custom_json",
            zone_ratio_mode=zone_ratio_mode,
            unload_zone_ratio=unl_share_total,
            entry_price=anchor_px,
            allocated_notional_usd=notional_usd,
            initial_entry_qty=initial_qty,
            single_level_qty=min_lvl_qty,
            anchor_index=anchor_idx,
            lower_price=prices[0],
            upper_price=prices[-1],
            stop_loss_price=sl_price,
            levels=levels,
        )


class GridBuilderFactory:
    @staticmethod
    def create(grid_cfg: GridConfig, sizer: GridCapitalSizer, spec_manager: SpecManager) -> BaseGridBuilder:
        if grid_cfg.mode == "arithmetic":
            return ArithmeticGridBuilder(grid_cfg, sizer, spec_manager)
        if grid_cfg.mode == "custom_json":
            return CustomJsonGridBuilder(grid_cfg, sizer, spec_manager)
        raise ValueError(f"Unsupported grid.mode: '{grid_cfg.mode}'")
