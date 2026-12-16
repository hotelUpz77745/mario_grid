# Path: MarioGridBot/CORE/GRID/grid_validator.py
# Role: Пре-трейд валидатор чертежа сетки (tickSize/stepSize, minQty, minNotional + запас, уникальность уровней, SL)

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List

from MarioGridBot.CORE.GRID.grid_builder import GridBlueprint
from MarioGridBot.CORE.spec_manager import SpecManager


@dataclass(frozen=True, slots=True)
class GridValidationResult:
    ok: bool
    errors: List[str] = field(default_factory=list)


class GridValidator:
    """
    Проверяет чертёж сетки ДО отправки рыночного входа на Binance Futures:
    исключает открытие позиции, вокруг которой невозможно корректно выставить лимитные ордера.
    """

    def __init__(self, spec_manager: SpecManager, min_notional_safety_ratio: float):
        self.spec_manager = spec_manager
        self.min_notional_safety_ratio = float(min_notional_safety_ratio)

    def validate(self, bp: GridBlueprint) -> GridValidationResult:
        errors: List[str] = []
        sym = bp.symbol

        if len(bp.levels) < 3:
            errors.append(f"Too few grid levels: {len(bp.levels)} < 3")
        if not (0 < bp.anchor_index < len(bp.levels) - 1):
            errors.append(f"Invalid anchor_index={bp.anchor_index} for {len(bp.levels)} levels")

        # Строгое возрастание и уникальность ценовых узлов
        for i in range(len(bp.levels) - 1):
            if bp.levels[i].price >= bp.levels[i + 1].price:
                errors.append(
                    f"Non-strictly ascending grid prices at idx {i}->{i + 1}: "
                    f"{bp.levels[i].price} >= {bp.levels[i + 1].price}"
                )

        # Валидация SL за краем закупочной зоны
        if bp.side == "LONG":
            if bp.stop_loss_price <= 0.0 or bp.stop_loss_price > bp.lower_price:
                errors.append(f"Invalid LONG SL={bp.stop_loss_price} vs lower={bp.lower_price}")
        else:
            if bp.stop_loss_price < bp.upper_price:
                errors.append(f"Invalid SHORT SL={bp.stop_loss_price} vs upper={bp.upper_price}")

        # Валидация начального MARKET-входа
        spec = self.spec_manager.get_spec(sym)
        if bp.initial_entry_qty < float(spec.min_qty):
            errors.append(f"initial_entry_qty={bp.initial_entry_qty} < min_qty={spec.min_qty}")
        elif not self.spec_manager.check_min_notional(
            sym, bp.initial_entry_qty, bp.entry_price, safety_ratio=self.min_notional_safety_ratio
        ):
            errors.append(
                f"initial_entry notional {bp.initial_entry_qty * bp.entry_price:.2f} < "
                f"minNotional {spec.min_notional_usd} (+{self.min_notional_safety_ratio * 100:.1f}%)"
            )

        # Валидация каждого рабочего лимитного уровня и сохранности объёмов рёбер
        acc_cnt = 0
        unl_cnt = 0
        unload_sum = 0.0
        for lvl in bp.levels:
            if lvl.role == "ANCHOR":
                continue
            q = lvl.order_qty if lvl.order_qty > 0.0 else lvl.base_qty
            if lvl.role == "ACCUMULATE":
                acc_cnt += 1
            elif lvl.role == "UNLOAD":
                unl_cnt += 1
                unload_sum += q
            if q < float(spec.min_qty):
                errors.append(f"Level[{lvl.index}] qty={q} < min_qty={spec.min_qty}")
            elif not self.spec_manager.check_min_notional(
                sym, q, lvl.price, safety_ratio=self.min_notional_safety_ratio
            ):
                errors.append(
                    f"Level[{lvl.index}] notional {q * lvl.price:.2f} < "
                    f"minNotional {spec.min_notional_usd} (+{self.min_notional_safety_ratio * 100:.1f}%)"
                )

        if bp.interval_qtys and len(bp.interval_qtys) != (len(bp.levels) - 1):
            errors.append(f"interval_qtys len={len(bp.interval_qtys)} != levels-1={len(bp.levels) - 1}")
        if unl_cnt > 0 and abs(unload_sum - bp.initial_entry_qty) > max(float(spec.step_size) * 1.01, 1e-8):
            errors.append(f"unload sum {unload_sum} != initial_entry_qty {bp.initial_entry_qty}")

        if acc_cnt == 0 or unl_cnt == 0:
            errors.append(f"Grid missing accumulate ({acc_cnt}) or unload ({unl_cnt}) levels")

        return GridValidationResult(ok=(len(errors) == 0), errors=errors)
